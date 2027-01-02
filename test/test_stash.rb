# frozen_string_literal: true

# SPDX-FileCopyrightText: Copyright (c) 2019-2026 Yegor Bugayenko
# SPDX-License-Identifier: MIT

require 'threads'
require 'timeout'
require_relative '../lib/pgtk/pool'
require_relative '../lib/pgtk/stash'
require_relative 'test__helper'

# Pool decorator that calls a block right after every exec,
# used by tests to deterministically inject a concurrent MOD
# into the window between @pool.exec and the stash write lock.
class HookedPool
  def initialize(pool, hook)
    @pool = pool
    @hook = hook
  end

  def start!
    @pool.start!
  end

  def version
    @pool.version
  end

  def dump
    @pool.dump
  end

  def transaction(&)
    @pool.transaction(&)
  end

  def exec(query, params = [], result = 0)
    @pool.exec(query, params, result).tap { @hook.call(query) }
  end
end

# Pool test.
# Author:: Yegor Bugayenko (yegor256@gmail.com)
# Copyright:: Copyright (c) 2017-2026 Yegor Bugayenko
# License:: MIT
class TestStash < Pgtk::Test
  def test_simple_insert
    fake_pool do |pool|
      assert_predicate(
        Integer(
          Pgtk::Stash.new(pool).exec(
            'INSERT INTO book (title) VALUES ($1) RETURNING id',
            ['Elegant Objects']
          )[0]['id'], 10
        ), :positive?
      )
    end
  end

  def test_non_trivial_queries
    fake_pool do |pool|
      pg = Pgtk::Stash.new(pool)
      [
        'VACUUM FULL',
        'START TRANSACTION',
        'REINDEX TABLE book',
        'TRUNCATE book',
        'CREATE TABLE tmp (id INT)',
        'ALTER TABLE tmp ADD COLUMN foo INT',
        'DROP TABLE tmp',
        'SET client_min_messages TO WARNING',
        "SET TIME ZONE 'America/Los_Angeles'"
      ].each do |q|
        pg.exec(q)
      end
    end
  end

  def test_postgres_write_commands
    stash = Pgtk::Stash.new(
      Object.new.tap do |pool|
        def pool.exec(*)
          []
        end
      end
    )
    [
      'CALL refresh_accounts()',
      'REFRESH MATERIALIZED VIEW account_totals',
      'MERGE INTO accounts USING account_updates ON accounts.id = account_updates.id'
    ].each { |query| stash.exec(query) }
  end

  def test_does_not_cache_sequence_functions
    calls = 0
    pool = Object.new
    pool.define_singleton_method(:exec) do |*|
      calls += 1
      []
    end
    stash = Pgtk::Stash.new(pool)
    stash.exec("SELECT nextval('events_id_seq')")
    stash.exec("SELECT nextval('events_id_seq')")
    assert_equal(2, calls, 'sequence functions must not be served from the read cache')
  end

  def test_select_with_keyword_in_string
    fake_pool do |pool|
      stash = Pgtk::Stash.new(pool)
      stash.exec('DROP TABLE IF EXISTS tmp CASCADE')
      stash.exec('CREATE TABLE tmp (id INT, title TEXT)')
      stash.exec("INSERT INTO tmp VALUES (1, 'COMMIT or ROLLBACK')")
      first = stash.exec("SELECT * FROM tmp WHERE title LIKE '%COMMIT%'")
      second = stash.exec("SELECT * FROM tmp WHERE title LIKE '%COMMIT%'")
      assert_equal(first.to_a, second.to_a)
      assert_same(first, second, 'SELECT with COMMIT in string must be cached')
    end
  end

  def test_pg_read_function_not_modify
    fake_pool do |pool|
      stash = Pgtk::Stash.new(pool)
      pool.exec('DROP TABLE IF EXISTS tmp CASCADE')
      pool.exec('CREATE TABLE tmp (id INT)')
      pool.exec('INSERT INTO tmp VALUES (1)')
      result = stash.exec("SELECT pg_table_size('tmp')")
      refute_nil(result)
      stash.exec('INSERT INTO tmp VALUES (2)')
      refute_same(result, stash.exec("SELECT pg_table_size('tmp')"), 'pg_*() result must not be cached')
    end
  end

  def test_write_statements_invalidate_target
    pool = Object.new
    calls = []
    pool.define_singleton_method(:exec) { |sql, *_args| (calls << sql) && [] }
    stash = Pgtk::Stash.new(pool)
    query = 'SELECT count(*) FROM account_totals'
    stash.exec(query)
    [
      'REFRESH MATERIALIZED VIEW account_totals',
      'MERGE INTO account_totals USING updates ON true WHEN MATCHED THEN DELETE'
    ].each { |statement| stash.exec(statement).tap { stash.exec(query) } }
    assert_equal(
      [
        query, 'REFRESH MATERIALIZED VIEW account_totals', query,
        'MERGE INTO account_totals USING updates ON true WHEN MATCHED THEN DELETE', query
      ], calls
    )
  end

  def test_caching
    fake_pool do |pool|
      stash = Pgtk::Stash.new(pool)
      query = 'SELECT count(*) FROM book'
      first = stash.exec(query)
      second = stash.exec(query)
      assert_equal(first.to_a, second.to_a)
      assert_same(first, second)
    end
  end

  def test_cache_invalidation
    fake_pool do |pool|
      stash = Pgtk::Stash.new(pool)
      query = 'SELECT count(*) FROM book'
      stash.exec(query).then do |first|
        stash.exec('INSERT INTO book (title) VALUES ($1)', ['New Book'])
        refute_same(first, stash.exec(query))
      end
    end
  end

  def test_cte_write_invalidates_cache
    fake_pool do |pool|
      stash = Pgtk::Stash.new(pool)
      stash.exec('INSERT INTO book (title) VALUES ($1)', ['Old Title'])
      query = 'SELECT title FROM book'
      first = stash.exec(query)
      assert_same(first, stash.exec(query), 'SELECT must be cached before the CTE write')
      stash.exec(
        [
          'WITH doomed AS (SELECT id FROM book WHERE title = $1)',
          'DELETE FROM book USING doomed WHERE book.id = doomed.id RETURNING book.title'
        ].join(' '),
        ['Old Title']
      )
      refute_same(
        first, stash.exec(query),
        'a data-modifying CTE (WITH ... DELETE) must invalidate a previously-cached SELECT on the same table'
      )
      assert_empty(stash.exec(query).to_a, 'the deleted row must be gone from the cached SELECT')
    end
  end

  def test_cte_read_stays_cached
    fake_pool do |pool|
      stash = Pgtk::Stash.new(pool)
      stash.exec('INSERT INTO book (title) VALUES ($1)', ['Readable'])
      query = 'WITH recent AS (SELECT title FROM book) SELECT title FROM recent'
      assert_same(
        stash.exec(query), stash.exec(query),
        'a read-only CTE (WITH ... SELECT) must still be cached as a read'
      )
    end
  end

  def test_paren_adjacent_cte_write_is_not_cached
    calls = 0
    pool = Object.new
    pool.define_singleton_method(:exec) do |*, &|
      calls += 1
      []
    end
    stash = Pgtk::Stash.new(pool)
    read = 'SELECT * FROM target'
    stash.exec(read)
    stash.exec(read)
    assert_equal(1, calls, 'SELECT must be cached before the CTE write')
    write = 'WITH doomed AS (SELECT id FROM src)DELETE FROM target WHERE id = 1'
    stash.exec(write)
    assert_equal(2, calls, 'the paren-adjacent CTE write must execute on its first run')
    stash.exec(read)
    assert_equal(3, calls, 'the paren-adjacent CTE write must invalidate cached reads of the target table')
    stash.exec(write)
    assert_equal(4, calls, 'the paren-adjacent CTE write must not be served from the read cache on repeat')
  end

  def test_invalidates_cache_for_underscored_table
    fake_pool do |pool|
      pool.exec('CREATE TABLE user_settings (id INTEGER PRIMARY KEY, value TEXT NOT NULL)')
      stash = Pgtk::Stash.new(pool)
      query = 'SELECT value FROM user_settings WHERE id = $1'
      stash.exec(query, [1]).then do |first|
        stash.exec('INSERT INTO user_settings (id, value) VALUES ($1, $2)', [1, 'x'])
        refute_same(
          first, stash.exec(query, [1]),
          'cannot invalidate cache for a write into a table whose name has an underscore'
        )
      end
    end
  end

  def test_invalidates_cache_for_digited_table
    fake_pool do |pool|
      pool.exec('CREATE TABLE audit_log_2024 (id INTEGER PRIMARY KEY, msg TEXT NOT NULL)')
      stash = Pgtk::Stash.new(pool)
      query = 'SELECT msg FROM audit_log_2024 WHERE id = $1'
      stash.exec(query, [1]).then do |first|
        stash.exec('INSERT INTO audit_log_2024 (id, msg) VALUES ($1, $2)', [1, 'x'])
        refute_same(
          first, stash.exec(query, [1]),
          'cannot invalidate cache for a write into a table whose name has a digit'
        )
      end
    end
  end

  def test_caches_select_from_digited_table
    fake_pool do |pool|
      pool.exec('CREATE TABLE audit_log_2024 (id INTEGER PRIMARY KEY, msg TEXT NOT NULL)')
      stash = Pgtk::Stash.new(pool)
      query = 'SELECT msg FROM audit_log_2024 WHERE id = $1'
      assert_same(
        stash.exec(query, [1]), stash.exec(query, [1]),
        'cannot cache a SELECT from a table whose name has a digit'
      )
    end
  end

  def test_tracks_table_after_only_keyword
    pool = Object.new
    pool.define_singleton_method(:exec) { |_sql, *_args| [] }
    stash = Pgtk::Stash.new(pool)
    stash.exec('SELECT * FROM ONLY accounts')
    tables = stash.instance_variable_get(:@stash)[:tables]
    assert_includes(tables, 'accounts')
    refute_includes(tables, 'ONLY')
  end

  def test_caching_with_params
    fake_pool do |pool|
      stash = Pgtk::Stash.new(pool)
      query = 'SELECT * FROM book WHERE title = $1'
      first = stash.exec(query, ['Elegant Objects'])
      second = stash.exec(query, ['Elegant Objects'])
      assert_equal(first.to_a, second.to_a)
      assert_same(first, second)
      refute_same(first, stash.exec(query, ['Different Title']))
    end
  end

  def test_snapshots_mutable_params_for_cache_key
    fake_pool do |pool|
      stash = Pgtk::Stash.new(pool)
      params = ['Elegant Objects']
      query = 'SELECT * FROM book WHERE title = $1'
      assert_same(
        stash.exec(query, params),
        params.tap do |values|
          values[0] = 'Different Title'
          values[0] = 'Elegant Objects'
        end.then { stash.exec(query, params) }
      )
    end
  end

  def test_keeps_whitespace_inside_literals
    fake_pool do |pool|
      stash = Pgtk::Stash.new(pool)
      stash.exec("INSERT INTO book (title) VALUES ('a  b')")
      assert_equal(['a  b'], pool.exec('SELECT title FROM book').map { |row| row['title'] })
      assert_equal(
        [['a  b'], ['a b']],
        ["'a  b'", "'a b'"].map do |literal|
          stash.exec("SELECT #{literal} AS value\n  FROM book LIMIT 1").map { |row| row['value'] }
        end,
        'each literal must reach PostgreSQL as written and get its own cache entry'
      )
    end
  end

  def test_keeps_whitespace_inside_any_kind_of_literal
    fake_pool do |pool|
      stash = Pgtk::Stash.new(pool)
      [
        'INSERT INTO book (title) VALUES ($$a  b$$)',
        "INSERT INTO book (title) VALUES ($$it's$$ || 'c  d')",
        "INSERT INTO book (title) VALUES (E'it\\'s' || 'e  f')"
      ].each { |query| stash.exec(query) }
      assert_equal(
        ['a  b', "it'sc  d", "it'se  f"],
        pool.exec('SELECT title FROM book ORDER BY id').map { |row| row['title'] },
        'every literal must reach PostgreSQL as written, whatever quoting comes before it'
      )
    end
  end

  def test_tracks_table_past_unbalanced_quote
    fake_pool do |pool|
      stash = Pgtk::Stash.new(pool)
      query = "SELECT $$it's$$ AS v, COUNT(*) AS c FROM\n  book WHERE title <> 'x'"
      assert_equal('0', stash.exec(query)[0]['c'])
      stash.exec("INSERT INTO\n  book (title) VALUES ('y')")
      assert_equal('1', stash.exec(query)[0]['c'], 'the write must reach the cached read of the same table')
    end
  end

  def test_refreshes_after_update_with_line_comment
    fake_pool do |pool|
      stash = Pgtk::Stash.new(pool)
      stash.exec("INSERT INTO book (title) VALUES ('old')")
      assert_equal(['old'], stash.exec('SELECT title FROM book').map { |row| row['title'] })
      stash.exec("UPDATE -- change title\nbook SET title = 'new'")
      assert_equal(
        ['new'], stash.exec('SELECT title FROM book').map { |row| row['title'] },
        'the commented update must reach the cached read of its table'
      )
    end
  end

  def test_refreshes_after_update_with_block_comment
    fake_pool do |pool|
      stash = Pgtk::Stash.new(pool)
      stash.exec("INSERT INTO book (title) VALUES ('old')")
      assert_equal(['old'], stash.exec('SELECT title FROM book').map { |row| row['title'] })
      stash.exec("UPDATE /* change\n title */book SET title = '--new'")
      assert_equal(
        ['--new'], stash.exec('SELECT title FROM book').map { |row| row['title'] },
        'the commented update must reach the cached read of its table'
      )
    end
  end

  def test_keeps_comment_markers_inside_literals
    fake_pool do |pool|
      stash = Pgtk::Stash.new(pool)
      stash.exec("INSERT INTO book (title) VALUES ('old')")
      assert_equal(['old'], stash.exec('SELECT title FROM book').map { |row| row['title'] })
      stash.exec("UPDATE\r  -- it's a comment\r  book SET title = '/* new' WHERE title <> $$*/$$")
      assert_equal(
        ['/* new'], stash.exec('SELECT title FROM book').map { |row| row['title'] },
        'a quote in a comment or a comment marker in a literal must not hide the table'
      )
    end
  end

  def test_query_with_semicolon
    fake_pool do |pool|
      stash = Pgtk::Stash.new(pool)
      assert_empty(stash.exec('SELECT * FROM book ;'))
      assert_empty(stash.exec('SELECT * FROM book;'))
    end
  end

  def test_invalidates_all_tables_in_multi_drop
    pool = Object.new
    calls = []
    pool.define_singleton_method(:exec) do |sql, *_args|
      calls << sql
      []
    end
    stash = Pgtk::Stash.new(pool)
    query = 'SELECT count(*) FROM second_table'
    stash.exec(query)
    stash.exec('DROP TABLE first_table, second_table')
    stash.exec(query)
    assert_equal([query, 'DROP TABLE first_table, second_table', query], calls)
  end

  def test_invalidates_table_created_by_select_into
    pool = Object.new
    calls = []
    pool.define_singleton_method(:exec) do |sql, *_args|
      calls << sql
      []
    end
    stash = Pgtk::Stash.new(pool)
    query = 'SELECT value FROM temporary_snapshot'
    stash.exec(query)
    stash.exec(query)
    stash.exec('SELECT 1 AS value INTO temporary_snapshot')
    stash.exec(query)
    assert_equal([query, 'SELECT 1 AS value INTO temporary_snapshot', query], calls)
  end

  def test_raise_no_tables_error
    fake_pool do |pool|
      stash = Pgtk::Stash.new(pool)
      assert_raises(ArgumentError) { stash.exec('SELECT 1;') }
      assert_raises(ArgumentError) { stash.exec('SELECT * FROM generate_series(1, 5);') }
    end
  end

  def test_version
    fake_pool do |pool|
      assert_match(/^\d+\.\d+/, Pgtk::Stash.new(pool).version)
    end
  end

  def test_transaction
    fake_pool do |pool|
      stash = Pgtk::Stash.new(pool)
      stash.exec('INSERT INTO book (title) VALUES ($1)', ['Transaction Test'])
      stash.transaction do |tx|
        assert_equal(
          'Transaction Test',
          tx.exec('SELECT title FROM book WHERE title = $1', ['Transaction Test'])[0]['title']
        )
        true
      end
    end
  end

  def test_rollback_does_not_cache
    rows = [{ 'id' => '1' }]
    pool = Object.new
    pool.define_singleton_method(:exec) do |sql, *_args|
      if sql.start_with?('SELECT')
        rows.map(&:dup)
      else
        []
      end
    end
    pool.define_singleton_method(:transaction) do |&block|
      txrows = rows.map(&:dup)
      tx = Object.new
      tx.define_singleton_method(:exec) do |sql, *_args|
        if sql.start_with?('SELECT')
          txrows.map(&:dup)
        else
          txrows << { 'id' => '2' }
          []
        end
      end
      block.call(tx).tap { rows.replace(txrows) }
    end
    stash = Pgtk::Stash.new(pool, refill: nil, capping: nil, retirement: nil)
    assert_raises(StandardError) do
      stash.transaction do |tx|
        tx.exec('INSERT INTO users VALUES (2)')
        assert_equal(%w[1 2], tx.exec('SELECT * FROM users').map { |row| row['id'] })
        raise(StandardError, 'rollback')
      end
    end
    assert_equal(%w[1], stash.exec('SELECT * FROM users').map { |row| row['id'] })
  end

  def test_start
    fake_pool do |pool|
      stash = Pgtk::Stash.new(pool)
      stash.exec('INSERT INTO book (title) VALUES ($1)', ['Start Test'])
      stash.start!
      assert_equal('Start Test', stash.exec('SELECT title FROM book WHERE title = $1', ['Start Test'])[0]['title'])
    end
  end

  def test_dump_empty_inner_state
    fake_pool do |pool|
      stash = Pgtk::Stash.new(pool)
      stash.start!
      stash.dump.then do |d|
        assert_includes(d, '0 stale queries in cache')
        assert_includes(d, '0 tables in cache')
      end
    end
  end

  def test_dump_not_started_inner_state
    fake_pool do |pool|
      stash = Pgtk::Stash.new(pool)
      stash.dump.then do |d|
        assert_includes(d, 'Not launched')
        assert_includes(d, '0 stale queries in cache')
        assert_includes(d, '0 tables in cache')
      end
    end
  end

  def test_dump_inner_state
    fake_pool do |pool|
      stash = Pgtk::Stash.new(pool)
      stash.start!
      stash.exec('INSERT INTO book (title) VALUES ($1)', ['My book'])
      7.times do
        stash.exec('SELECT id, title FROM book WHERE title = $1 ORDER BY id DESC', ['My book'])
      end
      8.times do
        stash.exec('SELECT id, title FROM book WHERE title = $1 ORDER BY id DESC', ['My book 2'])
      end
      5.times do
        stash.exec('SELECT title FROM book WHERE id = $1', [1])
      end
      3.times do
        stash.exec('SELECT title FROM book WHERE id = $1', [2])
      end
      stash.dump.then do |d|
        assert_includes(d, '0 stale queries in cache')
        assert_includes(d, '2 other queries in cache')
        assert_includes(d, '1 tables in cache')
        assert_includes(d, '2/15p/0s/')
        assert_includes(d, ': SELECT id, title')
        assert_includes(d, '2/8p/0s/')
        assert_includes(d, ': SELECT title')
      end
    end
  end

  def test_dump_reports_memory_footprint
    fake_pool do |pool|
      stash = Pgtk::Stash.new(pool)
      stash.start!
      stash.exec('INSERT INTO book (title) VALUES ($1)', ['My book'])
      empty = stash.dump[/~(\d+) bytes of RAM/, 1]
      refute_nil(empty, 'the dump must report the cache RAM footprint')
      10.times do |i|
        stash.exec('SELECT id, title FROM book WHERE title = $1', ["My book #{i}"])
      end
      assert_operator(
        Integer(stash.dump[/~(\d+) bytes of RAM/, 1]), :>, Integer(empty),
        'caching results must grow the reported footprint'
      )
    end
  end

  def test_cache_refills
    interval = 0.2
    fake_pool do |pool|
      stash = Pgtk::Stash.new(pool, refill: interval)
      stash.start!
      stash.exec('INSERT INTO book (title) VALUES ($1)', ['My book'])
      stash.exec('SELECT id, title FROM book WHERE title = $1 ORDER BY id DESC', ['My book'])
      stash.exec('SELECT id, title FROM book WHERE title = $1 ORDER BY id DESC', ['My book'])
      stash.exec('SELECT id, title FROM book WHERE title = $1 ORDER BY id DESC', ['My book'])
      assert_includes(stash.dump, '1/3p/0s/')
      stash.exec('INSERT INTO book (title) VALUES ($1)', ['My book'])
      assert_includes(stash.dump, '1/3p/1s/')
      sleep(interval * 2)
      assert_includes(stash.dump, '1/3p/0s/')
    end
  end

  def test_cache_refill_respects_pause
    fake_pool do |pool|
      stash = Pgtk::Stash.new(pool, refill: 0.1, delay: 4)
      stash.start!
      stash.exec('SELECT * FROM book')
      assert_includes(stash.dump, '1/1p/0s/')
      stash.exec("INSERT INTO book (title) VALUES ('Elegant Objects')")
      assert_includes(stash.dump, '1/1p/1s/')
      sleep(0.2)
      assert_includes(stash.dump, '1/1p/1s/')
    end
  end

  def test_caps_oldest_queries
    fake_pool do |pool|
      stash = Pgtk::Stash.new(pool, cap: 1, capping: 0.1)
      stash.start!
      stash.exec('INSERT INTO book (title) VALUES ($1)', ['1984'])
      5.times do |i|
        stash.exec('SELECT * FROM book WHERE id = $1', [i])
        sleep(0.01)
      end
      stash.exec('SELECT id FROM book')
      sleep(0.01)
      stash.exec('SELECT title FROM book')
      sleep(0.2)
      assert_includes(stash.dump, '1/1p/0s')
    end
  end

  def test_retire_oldest_queries
    fake_pool do |pool|
      stash = Pgtk::Stash.new(pool, retire: 0.1, capping: 0.1)
      stash.start!
      stash.exec('SELECT * FROM book WHERE id = $1', [1])
      assert_includes(stash.dump, '1/1p/0s')
      sleep(0.3)
      assert_includes(stash.dump, '1/1p/0s')
    end
  end

  def test_capper_prunes_tables_index
    fake_pool do |pool|
      stash = Pgtk::Stash.new(pool, cap: 1, capping: 0.1, refill: nil, retirement: nil)
      stash.start!
      stash.exec('SELECT id FROM book')
      sleep(0.02)
      stash.exec('SELECT title FROM book')
      sleep(0.4)
      inner = stash.instance_variable_get(:@stash)
      assert_equal(
        inner[:queries].keys.sort, (inner[:tables]['book'] || []).sort,
        'tables index must drop query strings evicted by the cap'
      )
    end
  end

  def test_retiree_prunes_tables_index
    fake_pool do |pool|
      stash = Pgtk::Stash.new(pool, retire: 0.1, retirement: 0.1, refill: nil, capping: nil)
      stash.start!
      stash.exec('SELECT id FROM book')
      stash.exec('SELECT title FROM book')
      sleep(0.5)
      assert_empty(
        stash.instance_variable_get(:@stash)[:tables],
        'tables index must drop query strings retired from cache'
      )
    end
  end

  def test_does_not_cache_current_timestamp
    fake_pool do |pool|
      stash = Pgtk::Stash.new(pool)
      stash.start!
      stash.exec('INSERT INTO book (title) VALUES ($1)', ['My book'])
      stash.exec('SELECT CURRENT_TIMESTAMP, title FROM book WHERE id = $1', [1])
      refute_includes(
        stash.dump, 'CURRENT_TIMESTAMP',
        'CURRENT_TIMESTAMP is non-deterministic and must not be cached'
      )
    end
  end

  def test_does_not_cache_random
    fake_pool do |pool|
      stash = Pgtk::Stash.new(pool)
      stash.start!
      stash.exec('INSERT INTO book (title) VALUES ($1)', ['My book'])
      stash.exec('SELECT RANDOM(), title FROM book WHERE id = $1', [1])
      refute_includes(stash.dump, 'RANDOM', 'RANDOM() is non-deterministic and must not be cached')
    end
  end

  def test_does_not_cache_gen_random_uuid
    fake_pool do |pool|
      stash = Pgtk::Stash.new(pool)
      stash.start!
      stash.exec('INSERT INTO book (title) VALUES ($1)', ['My book'])
      stash.exec('SELECT GEN_RANDOM_UUID(), title FROM book WHERE id = $1', [1])
      refute_includes(stash.dump, 'GEN_RANDOM_UUID', 'GEN_RANDOM_UUID() is non-deterministic and must not be cached')
    end
  end

  def test_not_count_queries_that_uncached
    fake_pool do |pool|
      stash = Pgtk::Stash.new(pool)
      stash.start!
      stash.exec('INSERT INTO book (title) VALUES ($1)', ['My book'])
      stash.exec('SELECT id, title, NOW() FROM book WHERE id = $1', [1])
      refute_includes(stash.dump, 'SELECT id, title, NOW()')
    end
  end

  def test_dumps_with_spaces_in_query
    fake_pool do |pool|
      stash = Pgtk::Stash.new(pool)
      stash.start!
      stash.exec('INSERT INTO book (title) VALUES ($1)', ['Test'])
      stash.exec('SELECT  title  FROM    book  WHERE id = $1', [1])
      assert_includes(stash.dump, 'queries in cache')
    end
  end

  def test_dumps_multiline_query_on_one_line
    fake_pool do |pool|
      stash = Pgtk::Stash.new(pool)
      stash.start!
      stash.exec("SELECT title\n  FROM book\n  WHERE id = $1", [1])
      assert_includes(stash.dump, ': SELECT title FROM book WHERE id = $1')
    end
  end

  # To reproduce fail test, you need add `sleep 2` to `@stash` iterator block.
  # For example:
  #   @stash[:queries]
  #        .map { |k, v| sleep 2; [k, v.values.sum { |vv| vv[:popularity] }, v.values.any? { |vv| vv[:stale] }] }
  #   ...
  #   @stash[:queries][q].each_keys do |k|
  #      sleep 2
  #      # ...
  #   end
  def test_preserves_stale_marker_on_refill
    fake_pool do |real_pool|
      deleted = false
      triggered = false
      stash = nil
      stash = Pgtk::Stash.new(
        HookedPool.new(
          real_pool,
          lambda do |q|
            next unless deleted && !triggered && q.start_with?('SELECT')
            triggered = true
            stash.exec('INSERT INTO book (title) VALUES ($1)', ['B'])
          end
        )
      )
      stash.exec('INSERT INTO book (title) VALUES ($1)', ['A'])
      stash.exec('SELECT title FROM book')
      stash.exec('DELETE FROM book WHERE title = $1', ['A'])
      deleted = true
      stash.exec('SELECT title FROM book')
      assert_includes(
        stash.exec('SELECT title FROM book').to_a.map do |r|
          r['title']
        end, 'B', 'cannot see row inserted during a concurrent stash refill'
      )
    end
  end

  def test_refill_does_not_clobber_fresh_cache
    fake_pool do |real_pool|
      gate = Concurrent::Event.new
      release = Concurrent::Event.new
      armed = Concurrent::AtomicBoolean.new(false)
      stash = Pgtk::Stash.new(
        HookedPool.new(
          real_pool,
          lambda do |q|
            next unless armed.value && q.include?('SELECT title FROM book')
            armed.make_false
            gate.set
            release.wait(10)
          end
        ),
        refill: nil, capping: nil, retirement: nil, delay: 0
      )
      stash.start!
      stash.exec('INSERT INTO book (title) VALUES ($1)', ['A'])
      stash.exec('SELECT title FROM book')
      stash.exec('DELETE FROM book WHERE title = $1', ['A'])
      armed.make_true
      stash.__send__(:replenish, 'SELECT title FROM book')
      raise(Timeout::Error, 'hook gate never reached') unless gate.wait(10)
      stash.exec('SELECT title FROM book')
      stash.exec('INSERT INTO book (title) VALUES ($1)', ['B'])
      stash.exec('SELECT title FROM book')
      release.set
      tpool = stash.instance_variable_get(:@tpool)
      tpool.shutdown
      tpool.wait_for_termination(10)
      assert_includes(
        stash.exec('SELECT title FROM book').to_a.map do |r|
          r['title']
        end, 'B', 'refill task clobbered fresh cache with its stale snapshot'
      )
    end
  end

  def test_refill_skips_when_modify_in_flight
    fake_pool do |real_pool|
      selected = Concurrent::Event.new
      committed = Concurrent::Event.new
      applied = Concurrent::Event.new
      armed = Concurrent::AtomicBoolean.new(false)
      stash = Pgtk::Stash.new(
        HookedPool.new(
          real_pool,
          lambda do |q|
            next unless armed.value
            if q.include?('SELECT title FROM book')
              selected.set
              raise(Timeout::Error, 'modify never committed') unless committed.wait(10)
            elsif q.start_with?('INSERT INTO book')
              committed.set
              raise(Timeout::Error, 'refill never finished') unless applied.wait(10)
            end
          end
        ),
        refill: nil, capping: nil, retirement: nil, delay: 0
      )
      stash.start!
      stash.exec('INSERT INTO book (title) VALUES ($1)', ['A'])
      stash.exec('SELECT title FROM book')
      stash.exec('INSERT INTO book (title) VALUES ($1)', ['B'])
      armed.make_true
      Thread.new do
        raise(Timeout::Error, 'refill SELECT never reached PG') unless selected.wait(10)
        stash.exec('INSERT INTO book (title) VALUES ($1)', ['C'])
      end.tap do
        stash.__send__(:replenish, 'SELECT title FROM book')
        tpool = stash.instance_variable_get(:@tpool)
        tpool.shutdown
        tpool.wait_for_termination(10)
        armed.make_false
        assert_includes(
          stash.exec('SELECT title FROM book').to_a.map { |r| r['title'] }.tap { applied.set },
          'C', 'refill task cleared :stale with pre-commit data while a modify was in flight'
        )
      end.join
    end
  end

  def test_cold_miss_marks_stale_on_race
    fake_pool do |real_pool|
      triggered = false
      stash = nil
      stash = Pgtk::Stash.new(
        HookedPool.new(
          real_pool,
          lambda do |q|
            next if triggered
            next unless q.start_with?('SELECT title FROM book')
            triggered = true
            stash.exec('INSERT INTO book (title) VALUES ($1)', ['B'])
          end
        )
      )
      stash.exec('SELECT title FROM book')
      assert_includes(
        stash.exec('SELECT title FROM book').to_a.map do |r|
          r['title']
        end, 'B', 'cannot see row inserted during a cold-miss SELECT'
      )
    end
  end

  def test_two_writes_same_tick_marks_cache_stillborn
    fake_pool do |real_pool|
      triggered = false
      stash = nil
      frozen = Time.now
      stash = Pgtk::Stash.new(
        HookedPool.new(
          real_pool,
          lambda do |q|
            next if triggered
            next unless q.start_with?('SELECT title FROM book')
            triggered = true
            stash.exec('INSERT INTO book (title) VALUES ($1)', ['B'])
          end
        ),
        refill: nil, capping: nil, retirement: nil
      )
      Time.stub(:now, frozen) do
        stash.exec('INSERT INTO book (title) VALUES ($1)', ['A'])
      end
      Time.stub(:now, frozen) do
        stash.exec('SELECT title FROM book')
      end
      assert_includes(
        stash.exec('SELECT title FROM book').map { |r| r['title'] },
        'B',
        'must detect stillborn cache when two writes share the same clock tick'
      )
    end
  end

  def test_replenish_survives_eviction
    fake_pool do |pool|
      stash = Pgtk::Stash.new(pool, refill: nil, capping: nil, retirement: nil, delay: 0)
      stash.start!
      stash.exec('INSERT INTO book (title) VALUES ($1)', ['A'])
      stash.exec('SELECT title FROM book')
      stash.exec('DELETE FROM book WHERE title = $1', ['A'])
      query = 'SELECT title FROM book'
      target = stash.instance_variable_get(:@stash)[:queries][query]
      target.define_singleton_method(:keys) do
        snapped = super()
        snapped.each { |k| delete(k) }
        snapped
      end
      stash.__send__(:replenish, query)
      tpool = stash.instance_variable_get(:@tpool)
      tpool.shutdown
      tpool.wait_for_termination(10)
      assert(
        stash.instance_variable_get(:@stash)[:queries][query]&.values&.none? { |h| h[:stale] },
        'replenish must not crash or leave entries stale when keys vanish between snapshot and access'
      )
    end
  end

  def test_concurrent_stash_iteration_is_safe
    fake_pool do |pool|
      stash = Pgtk::Stash.new(pool, threads: 1, refill: 1)
      stash.start!
      Threads.new(10).assert(10) do
        sleep(0.25)
        10.times do
          stash.exec('INSERT INTO book (title) VALUES ($1)', ['My book'])
          stash.exec('SELECT id, title FROM book WHERE id = $1', [rand(1..100)])
          stash.exec("SELECT id, title FROM book WHERE id = $1 OR 1 = #{rand(1..100)}", [rand(1..100)])
          sleep(0.25)
        end
        sleep(0.25)
      end
    end
  end

  def test_select_stays_consistent_under_writers
    fake_pool(8) do |pool|
      pool.exec('CREATE TABLE node (id INTEGER PRIMARY KEY, payload TEXT NOT NULL)')
      stash = Pgtk::Stash.new(pool, refill: 0.3, delay: 4, capping: 5, retirement: 5, retire: 600)
      stash.start!
      hammer(stash, 16, 2, 4, 10)
      sleep(stash.instance_variable_get(:@refill) + stash.instance_variable_get(:@delay) + 2)
      assert_empty(diverged(stash, pool, 16), 'stash diverged from DB after settled load')
    end
  end

  def test_list_query_converges_after_writers
    fake_pool(8) do |pool|
      pool.exec('CREATE TABLE node (id INTEGER PRIMARY KEY, payload TEXT NOT NULL)')
      stash = Pgtk::Stash.new(pool, refill: 0.3, delay: 4, capping: 5, retirement: 5, retire: 600)
      stash.start!
      hammer(stash, 16, 2, 4, 10)
      sleep(stash.instance_variable_get(:@refill) + stash.instance_variable_get(:@delay) + 2)
      assert_empty(ghosts(stash, pool), 'list query keeps returning ghost ids whose rows no longer exist in DB')
    end
  end

  def test_cache_hit_does_not_block_on_reader
    fake_pool do |pool|
      stash = Pgtk::Stash.new(pool, refill: nil, capping: nil, retirement: nil)
      stash.start!
      stash.exec('INSERT INTO book (title) VALUES ($1)', ['Elegant Objects'])
      query = 'SELECT id, title FROM book WHERE id = $1'
      stash.exec(query, [1])
      Thread.new { stash.instance_variable_get(:@entrance).with_read_lock { sleep(3) } }
      sleep(0.5)
      assert_equal(
        'Elegant Objects',
        Timeout.timeout(2) { stash.exec(query, [1]) }.first['title'],
        'a cache hit must not serialize through the writer while a reader holds the lock'
      )
    end
  end

  def test_cache_hit_bumps_popularity
    fake_pool do |pool|
      stash = Pgtk::Stash.new(pool, refill: nil, capping: nil, retirement: nil)
      stash.start!
      stash.exec('INSERT INTO book (title) VALUES ($1)', ['Elegant Objects'])
      query = 'SELECT id, title FROM book WHERE id = $1'
      5.times { stash.exec(query, [1]) }
      assert_equal(
        5,
        stash.instance_variable_get(:@stash)[:queries][query].values.first[:popularity].value,
        'every cache hit must bump popularity'
      )
    end
  end

  def test_cached_count_does_not_block_on_reader
    fake_pool do |pool|
      stash = Pgtk::Stash.new(pool, refill: nil, capping: nil, retirement: nil)
      stash.start!
      stash.exec('INSERT INTO book (title) VALUES ($1)', ['Elegant Objects'])
      stash.exec('SELECT id, title FROM book WHERE id = $1', [1])
      Thread.new { stash.instance_variable_get(:@entrance).with_read_lock { sleep(3) } }
      sleep(0.5)
      assert_includes(
        Timeout.timeout(2) { stash.dump },
        'queries cached',
        'counting cached entries must take the read lock, not the writer'
      )
    end
  end

  def test_select_does_not_clear_stale_marker
    fake_pool do |pool|
      stash = Pgtk::Stash.new(pool, refill: nil, capping: nil, retirement: nil)
      stash.exec('INSERT INTO book (title) VALUES ($1)', ['A'])
      stash.exec('SELECT title FROM book')
      stash.exec('INSERT INTO book (title) VALUES ($1)', ['B'])
      stash.exec('SELECT title FROM book')
      refute_nil(
        stash.instance_variable_get(:@stash)[:queries]['SELECT title FROM book'].values.first[:stale],
        'cache must not clear the stale marker; only replenish should clear it'
      )
    end
  end

  def test_cascade_delete_invalidates_child_cache
    fake_pool do |pool|
      pool.exec('CREATE TABLE org (id INTEGER PRIMARY KEY)')
      pool.exec(<<~SQL)
        CREATE TABLE node (
          id INTEGER PRIMARY KEY,
          org_id INTEGER REFERENCES org(id) ON DELETE CASCADE,
          ip TEXT NOT NULL
        )
      SQL
      stash = Pgtk::Stash.new(pool, refill: nil, capping: nil, retirement: nil)
      stash.start!
      stash.exec('INSERT INTO org (id) VALUES ($1)', [1])
      stash.exec('INSERT INTO node (id, org_id, ip) VALUES ($1, $2, $3)', [42, 1, '10.0.0.1'])
      stash.exec('SELECT ip FROM node WHERE id = $1', [42])
      stash.exec('DELETE FROM org WHERE id = $1', [1])
      assert_nil(
        stash.exec('SELECT ip FROM node WHERE id = $1', [42]).first,
        'cannot serve cached node row after parent org was cascade-deleted'
      )
    end
  end

  def test_inflight_under_concurrent_modifies
    fake_pool(4) do |pool|
      stash = Pgtk::Stash.new(pool)
      stash.start!
      Array.new(4) do
        Thread.new do
          10.times do
            stash.exec('UPDATE book SET title = $2 WHERE title = $1', [SecureRandom.hex(4), SecureRandom.hex(4)])
          end
        end
      end.each(&:join)
      assert_equal(
        0, stash.instance_variable_get(:@stash)[:table_inflight]['book']&.value,
        'inflight must be 0 after concurrent modifies'
      )
    end
  end

  def test_volatile_table_is_never_cached
    fake_pool do |pool|
      stash = Pgtk::Stash.new(pool, volatile: ['book'])
      stash.exec('INSERT INTO book (title) VALUES ($1)', ['Volatile'])
      query = 'SELECT title FROM book WHERE title = $1'
      stash.exec(query, ['Volatile']).then do |first|
        refute_same(first, stash.exec(query, ['Volatile']), 'a volatile table must never be cached')
      end
    end
  end

  def test_non_volatile_table_still_cached
    fake_pool do |pool|
      stash = Pgtk::Stash.new(pool, volatile: ['invocation'])
      stash.exec('INSERT INTO book (title) VALUES ($1)', ['Cacheable'])
      query = 'SELECT title FROM book WHERE title = $1'
      stash.exec(query, ['Cacheable']).then do |first|
        assert_same(first, stash.exec(query, ['Cacheable']), 'a non-volatile table must still be cached')
      end
    end
  end

  def test_volatile_ignores_name_in_string_literal
    fake_pool do |pool|
      stash = Pgtk::Stash.new(pool, volatile: ['book'])
      stash.exec('DROP TABLE IF EXISTS tmp CASCADE')
      stash.exec('CREATE TABLE tmp (id INT, title TEXT)')
      stash.exec("INSERT INTO tmp VALUES (1, 'from book')")
      query = "SELECT title FROM tmp WHERE title LIKE '%book%'"
      stash.exec(query).then do |first|
        assert_same(first, stash.exec(query), 'the volatile name inside a string literal must not disable caching')
      end
    end
  end

  def test_volatile_propagates_into_transaction
    fake_pool do |pool|
      stash = Pgtk::Stash.new(pool, volatile: ['book'])
      stash.exec('INSERT INTO book (title) VALUES ($1)', ['Tx'])
      query = 'SELECT title FROM book WHERE title = $1'
      stash.transaction do |tx|
        tx.exec(query, ['Tx']).then do |first|
          refute_same(first, tx.exec(query, ['Tx']), 'volatile bypass must hold inside a transaction')
        end
        true
      end
    end
  end

  def test_volatile_propagates_into_session
    fake_pool do |pool|
      stash = Pgtk::Stash.new(pool, volatile: ['book'])
      stash.exec('INSERT INTO book (title) VALUES ($1)', ['Sess'])
      query = 'SELECT title FROM book WHERE title = $1'
      stash.session do |s|
        s.exec(query, ['Sess']).then do |first|
          refute_same(first, s.exec(query, ['Sess']), 'volatile bypass must hold inside a session')
        end
        true
      end
    end
  end

  def test_volatile_accepts_symbol_names
    fake_pool do |pool|
      stash = Pgtk::Stash.new(pool, volatile: [:book])
      stash.exec('INSERT INTO book (title) VALUES ($1)', ['Sym'])
      query = 'SELECT title FROM book WHERE title = $1'
      stash.exec(query, ['Sym']).then do |first|
        refute_same(first, stash.exec(query, ['Sym']), 'a symbol volatile name must be coerced and honoured')
      end
    end
  end

  def test_volatile_defaults_to_empty_and_caches
    fake_pool do |pool|
      stash = Pgtk::Stash.new(pool, volatile: nil)
      stash.exec('INSERT INTO book (title) VALUES ($1)', ['Nil'])
      query = 'SELECT title FROM book WHERE title = $1'
      stash.exec(query, ['Nil']).then do |first|
        assert_same(first, stash.exec(query, ['Nil']), 'nil volatile must behave like an empty list')
      end
    end
  end

  def test_readme_passes_only_known_keywords
    allowed = Pgtk::Stash.instance_method(:initialize).parameters.filter_map { |type, name| name if type == :key }
    snippets = File.read(File.join(__dir__, '../README.md')).scan(/```ruby[^`]*Pgtk::Stash\.new\([^`]*```/m)
    refute_empty(snippets, 'the README must show how to configure the stash')
    snippets.each do |snippet|
      snippet.scan(/^\s+([a-z_]+):/) do |(kw)|
        assert_includes(allowed, kw.to_sym, "the README passes #{kw}: which Pgtk::Stash does not accept")
      end
    end
  end

  def test_forwards_the_block_to_the_pool
    stash =
      Pgtk::Stash.new(
        Class.new do
          def exec(_query, _args = [], _result = 0)
            return yield(:live) if block_given?
            [{ 'n' => 1 }]
          end
        end.new
      )
    assert_equal(
      :live, stash.exec('SELECT * FROM book') { |res| res },
      'a read with a block must receive the live result of the pool'
    )
    assert_equal(
      :live, stash.exec('INSERT INTO book (title) VALUES ($1)', ['x']) { |res| res },
      'a modifying query with a block must receive the live result too'
    )
  end

  private

  def hammer(stash, count, writers, readers, seconds)
    stop = Concurrent::AtomicBoolean.new(false)
    crashes = Concurrent::Array.new
    (
      Array.new(writers) { Thread.new { spam(stash, count, stop, crashes) } } +
      Array.new(readers) { Thread.new { scan(stash, stop, crashes) } }
    ).tap do
      sleep(seconds)
      stop.make_true
    end.each(&:join)
    assert_empty(crashes, "thread crashed: #{crashes.first}")
  end

  def spam(stash, count, stop, crashes)
    until stop.value
      id = rand(count)
      begin
        stash.exec('INSERT INTO node (id, payload) VALUES ($1, $2)', [id, "p-#{id}-#{rand(1_000_000)}"])
        stash.exec('DELETE FROM node WHERE id = $1', [id])
      rescue PG::UniqueViolation
        next
      end
    end
  rescue StandardError => e
    crashes << "writer: #{e.class}: #{e.message}"
  end

  def scan(stash, stop, crashes)
    until stop.value
      ids = stash.exec('SELECT id FROM node ORDER BY id').map { |r| Integer(r['id'], 10) }
      ids.each { |id| stash.exec('SELECT payload FROM node WHERE id = $1', [id]) }
    end
  rescue StandardError => e
    crashes << "reader: #{e.class}: #{e.message}"
  end

  def diverged(stash, pool, count)
    truth = pool.exec('SELECT id, payload FROM node').to_h { |r| [Integer(r['id'], 10), r['payload']] }
    bugs = []
    count.times do |id|
      cached = stash.exec('SELECT payload FROM node WHERE id = $1', [id]).first
      expected = truth[id]
      if expected.nil?
        bugs << "id=#{id}: stash=#{cached.inspect}, DB has no row" unless cached.nil?
      elsif cached.nil? || cached['payload'] != expected
        bugs << "id=#{id}: stash=#{cached.inspect}, DB=#{expected.inspect}"
      end
    end
    bugs
  end

  def ghosts(stash, pool)
    stash.exec('SELECT id FROM node ORDER BY id').map do |r|
      Integer(r['id'], 10)
    end - pool.exec('SELECT id FROM node').map do |r|
      Integer(r['id'], 10)
    end
  end
end
