# frozen_string_literal: true

# SPDX-FileCopyrightText: Copyright (c) 2019-2026 Yegor Bugayenko
# SPDX-License-Identifier: MIT

require 'concurrent-ruby'
require 'joined'
require 'loog'
require 'objspace'
require 'strscan'
require 'tago'
require_relative '../pgtk'

# Database query cache implementation.
#
# Provides a caching layer for PostgreSQL queries, automatically invalidating
# the cache when tables are modified. Read queries are cached while write
# queries bypass the cache and invalidate related cached entries.
#
# Tables that are too write-heavy to benefit from caching can be listed
# via the +volatile:+ constructor parameter; any read whose FROM/JOIN
# set touches one of them bypasses the cache entirely.
#
# Thread-safe with read-write locking.
#
# The implementation is very naive! Use it at your own risk.
#
# @example Basic usage
#   pool = Pgtk::Pool.new(...)
#   stash = Pgtk::Stash.new(pool, cap: 1000, refill: 30)
#   stash.start!
#   result = stash.exec('SELECT * FROM users WHERE id = $1', [42])
#
# Author:: Yegor Bugayenko (yegor256@gmail.com)
# Copyright:: Copyright (c) 2019-2026 Yegor Bugayenko
# License:: MIT
class Pgtk::Stash
  MODS = %w[
    INSERT DELETE UPDATE LOCK VACUUM TRANSACTION COMMIT ROLLBACK
    REINDEX TRUNCATE CREATE ALTER DROP SET START CALL REFRESH MERGE
  ].freeze
  MODS_RE = Regexp.new("\\A(#{MODS.join('|')})(\\s|$)")
  WITH_RE = /\AWITH(\s|$)/

  IDENT = '[a-z_][a-z0-9_]*'

  ALTS = [
    'UPDATE', 'INSERT INTO', 'DELETE FROM', 'ALTER TABLE',
    'DROP TABLE', 'MERGE INTO', 'REFRESH MATERIALIZED VIEW'
  ].freeze
  ALTS_RE = Regexp.new("(?<=^|\\s|\\))(?:#{ALTS.join('|')})\\s(#{IDENT})(?=[^a-z0-9_]|$)")
  DROP_RE = /
    (?:^|\s)DROP\s+TABLE\s+(?:IF\s+EXISTS\s+)?((?:#{IDENT}\s*,\s*)*#{IDENT})(?=\s*(?:CASCADE|RESTRICT|;|$))
  /ix
  TRUNCATE_RE = /
    (?:^|\s)TRUNCATE\s+(?:TABLE\s+)?
    ((?:(?:ONLY\s+)?#{IDENT}\s*\*?\s*,\s*)*(?:ONLY\s+)?#{IDENT})\s*\*?
    (?=\s*(?:RESTART\s+IDENTITY|CONTINUE\s+IDENTITY|CASCADE|RESTRICT|;|$))
  /ix
  SELECT_INTO_RE = Regexp.new("\\bINTO\\s+(?:TEMP(?:ORARY)?\\s+)?(#{IDENT})(?=[^a-z0-9_]|$)", Regexp::IGNORECASE)

  READS_RE = Regexp.new("(?<=^|\\s)(?:FROM|JOIN)\\s(?:ONLY\\s+)?(#{IDENT})(?=\\s|;|$)")

  NONDETERMINISTIC = /
    \b(?:NOW|CURRENT_TIMESTAMP|CURRENT_DATE|CURRENT_TIME|
    LOCALTIMESTAMP|LOCALTIME|RANDOM|GEN_RANDOM_UUID|
    CLOCK_TIMESTAMP|NEXTVAL|CURRVAL|SETVAL)(?:\s*\(|(?=[^a-z0-9_]|$))
  /ix

  private_constant :MODS, :ALTS, :IDENT, :MODS_RE, :WITH_RE, :ALTS_RE, :READS_RE, :NONDETERMINISTIC
  private_constant :DROP_RE, :TRUNCATE_RE, :SELECT_INTO_RE

  # Initialize a new Stash with query caching.
  #
  # Set any of the intervals to nil to disable the cron.
  #
  # @param [Object] pool The underlying connection pool
  # @param [Hash] stash Internal cache structure
  # @param [Float] refill Interval in seconds between background refill tasks
  # @param [Float] delay A pause in seconds before making a refill
  # @param [Integer] maxqueue Maximum number of refilling tasks in the thread pool queue
  # @param [Integer] threads Number of worker threads for cache refilling
  # @param [Integer] cap Maximum number of cached query results to retain
  # @param [Float] capping Interval in seconds between cache cap enforcement tasks
  # @param [Integer] retire Maximum age in seconds to keep a query in cache
  # @param [Float] retirement Interval in seconds between retirement tasks
  # @param [Loog] loog Logger instance
  # @param [Concurrent::ReentrantReadWriteLock] entrance Read-write lock for thread-safe access
  # @param [Array<String>] volatile Table names that must never be cached
  # @param [Boolean] cache Whether to cache reads in this stash
  def initialize(
    pool,
    stash: { queries: {}, tables: {}, table_mod: {}, table_inflight: {} },
    loog: Loog::NULL,
    entrance: Concurrent::ReentrantReadWriteLock.new,
    volatile: [],
    cache: true,
    refill: 16,
    delay: 0,
    maxqueue: 128,
    threads: 4,
    cap: 10_000,
    capping: 60,
    retire: 15 * 60,
    retirement: 60
  )
    @pool = pool
    @stash = stash
    @stash[:table_mod] ||= {}
    unless @stash[:table_inflight].default_proc
      @stash[:table_inflight] = Hash.new { |h, k| h[k] = Concurrent::AtomicFixnum.new(0) }
    end
    @loog = loog
    @entrance = entrance
    @volatile = Array(volatile).map(&:to_s).freeze
    @cache = cache
    @refill = refill
    @delay = delay
    @maxqueue = maxqueue
    @threads = threads
    @cap = cap
    @capping = capping
    @retire = retire
    @retirement = retirement
  end

  # Start the connection pool and launch background cache management tasks.
  #
  # @return [void]
  def start!
    @pool.start!
    cascade!
    launch!
  end

  # Get the PostgreSQL server version.
  # @return [String] Version string of the database server
  def version
    @pool.version
  end

  # Convert internal state into text.
  #
  # @return [String] Multi-line text representation of the current cache state
  def dump
    @entrance.with_read_lock do
      body(queries)
    end
  end

  # Execute a SQL query with optional caching.
  #
  # When a block is given, it is forwarded to the pool and receives the live
  # +PG::Result+, as in +Pgtk::Pool#exec+. Such a query is not cached, since
  # the cache holds rows and not an open result, but a modifying one still
  # invalidates everything it touches.
  #
  # @param [String, Array<String>] query The SQL query
  # @param [Array] params Query parameters
  # @param [Integer] result Result format code
  # @return [PG::Result] Query result object
  def exec(query, params = [], result = 0, &)
    pure = (query.is_a?(Array) ? query.join(' ') : query).gsub(/\s+/, ' ').strip
    if MODS_RE.match?(pure) || SELECT_INTO_RE.match?(pure) || (WITH_RE.match?(pure) && ALTS_RE.match?(pure))
      modify(pure, params, result, targets(uncommented(pure)), &)
    elsif block_given? || uncacheable?(pure)
      @pool.exec(pure, params, result, &)
    else
      select(pure, params, result)
    end
  end

  # Execute a database transaction.
  #
  # @yield [Pgtk::Stash] A stash connected to the transaction
  # @return [Object] The result of the block
  def transaction
    @pool.transaction do |t|
      yield(
        Pgtk::Stash.new(t, stash: @stash, loog: @loog, entrance: @entrance, volatile: @volatile, cache: false)
      )
    end.tap { invalidate! }
  end

  # Run statements on a single connection, without a transaction.
  #
  # @yield [Pgtk::Stash] A stash bound to the connection
  # @return [Object] The result of the block
  def session
    @pool.session do |t|
      yield(Pgtk::Stash.new(t, stash: @stash, loog: @loog, entrance: @entrance, volatile: @volatile))
    end
  end

  private

  def queries
    @stash[:queries].map do |q, kk|
      {
        q: q.dup,
        c: kk.values.count,
        p: kk.values.sum { |vv| vv[:popularity]&.value || 0 },
        s: kk.values.count { |vv| vv[:stale] },
        u: kk.values.map { |vv| vv[:used] }.max || Time.now
      }
    end
  end

  def body(list)
    [
      @pool.dump,
      '',
      header,
      if @tpool
        "  #{@tpool.queue_length} tasks in the thread pool"
      else
        '  Not launched yet'
      end,
      "  #{cached} queries cached (#{cached > @cap ? 'above' : 'below'} the cap)",
      "  ~#{footprint} bytes of RAM occupied by cache",
      "  #{@stash[:tables].count} tables in cache",
      "  #{list.sum { |a| a[:s] }} stale queries in cache:",
      stale(list),
      "  #{list.count { |a| a[:s].zero? }} other queries in cache:",
      fresh(list)
    ].join("\n")
  end

  def header
    [
      'Pgtk::Stash (',
      [
        "threads=#{@threads}",
        "maxqueue=#{@maxqueue}",
        if @refill
          [
            "refill=#{@refill}s",
            "delay=#{@delay}s"
          ]
        else
          'no refilling'
        end,
        if @capping
          [
            "capping=#{@capping}s",
            "cap=#{@cap}"
          ]
        else
          'no capping'
        end,
        if @retirement
          [
            "retirement=#{@retirement}s",
            "retire=#{@retire}"
          ]
        else
          'no retirement'
        end
      ].flatten.join(', '),
      '):'
    ].join
  end

  def stale(list)
    items = list.select { |a| a[:s].positive? }.sort_by { -_1[:p] }.take(8)
    items.map! { |a| "    #{a[:c]}/#{a[:p]}p/#{a[:s]}s/#{a[:u].ago}: #{a[:q]}" }
    items
  end

  def fresh(list)
    items = list.select { |a| a[:s].zero? }.sort_by { -_1[:p] }.take(16)
    items.map! { |a| "    #{a[:c]}/#{a[:p]}p/#{a[:s]}s/#{a[:u].ago}: #{a[:q]}" }
    items
  end

  def uncacheable?(pure)
    /(^|\s)pg_[a-z_]+\(/.match?(pure) || (!@volatile.empty? && @volatile.intersect?(pure.scan(READS_RE).flatten))
  end

  # Replace SQL comments with spaces, since PostgreSQL treats them as
  # whitespace; string literals and quoted identifiers are kept intact.
  # Line breaks are already collapsed here, so a line comment runs to the end,
  # exactly as in the statement that is sent to the pool.
  def uncommented(sql)
    out = +''
    scanner = StringScanner.new(sql)
    until scanner.eos?
      if scanner.scan(/'(?:[^']|'')*'|"(?:[^"]|"")*"/)
        out << scanner.matched
      elsif scanner.scan(/--[^\n]*/)
        out << ' '
      elsif scanner.scan(%r{/\*})
        skip(scanner)
        out << ' '
      else
        out << scanner.scan(%r{[^'"/-]+|.}m)
      end
    end
    out.gsub(/\s+/, ' ').strip
  end

  # Skip the rest of a block comment, which PostgreSQL allows to be nested.
  def skip(scanner)
    depth = 1
    until depth.zero? || scanner.eos?
      if scanner.scan(%r{/\*})
        depth += 1
      elsif scanner.scan(%r{\*/})
        depth -= 1
      else
        scanner.getch
      end
    end
  end

  # Derive the names of all tables a modifying statement touches.
  def targets(pure)
    tables = pure.scan(ALTS_RE).flatten + pure.scan(SELECT_INTO_RE).flatten
    dropped = pure.match(DROP_RE)
    tables.concat(dropped[1].scan(/[a-z_][a-z0-9_]*/o)) if dropped
    truncated = pure.match(TRUNCATE_RE)
    tables.concat(truncated[1].scan(/(?:ONLY\s+)?(#{IDENT})/io).flatten) if truncated
    tables.uniq
  end

  def modify(pure, params, result, tables, &)
    affected = (tables + tables.flat_map { |t| @cascades&.fetch(t, []) || [] }).uniq
    affected.each { |t| @stash[:table_inflight][t].increment }
    begin
      @pool.exec(pure, params, result, &).tap do
        now = Time.now
        @entrance.with_write_lock do
          affected.each do |t|
            @stash[:table_inflight][t].decrement
            @stash[:table_mod][t] = (@stash[:table_mod][t] || 0) + 1
            @stash[:tables][t]&.each do |q|
              @stash[:queries][q]&.each_key do |key|
                @stash[:queries][q][key][:stale] = now
              end
            end
          end
        end
      end
    rescue StandardError
      affected.each { |t| @stash[:table_inflight][t].decrement }
      raise
    end
  end

  def select(pure, params, result)
    return @pool.exec(pure, params, result) unless @cache
    key = immutable(params)
    ret = @stash.dig(:queries, pure, key, :ret)
    if ret.nil? || @stash.dig(:queries, pure, key, :stale)
      tables = pure.scan(READS_RE).flatten
      tables.uniq!
      marks = tables.to_h { |t| [t, @stash[:table_mod][t]] }
      ret = @pool.exec(pure, params, result)
      cache(pure, key, result, ret, tables, marks) unless pure.match?(NONDETERMINISTIC)
    end
    bump(pure, key) if @stash.dig(:queries, pure, key)
    ret
  end

  def invalidate!
    now = Time.now
    @entrance.with_write_lock do
      @stash[:queries].each_value do |entries|
        entries.each_value { |entry| entry[:stale] = now }
      end
    end
  end

  def cache(pure, key, result, ret, tables, marks)
    raise(ArgumentError, "No tables at #{pure.inspect}") if tables.empty?
    @entrance.with_write_lock do
      tables.each do |t|
        @stash[:tables][t] = [] if @stash[:tables][t].nil?
        @stash[:tables][t].append(pure).uniq!
      end
      @stash[:queries][pure] ||= {}
      existing = @stash[:queries][pure][key]
      stillborn = tables.any? { |t| (cur = @stash[:table_mod][t]) && cur != marks[t] }
      entry = { ret:, params: key, result:, used: Time.now }
      entry[:stale] =
        if existing && existing[:stale]
          existing[:stale]
        elsif stillborn
          Time.now
        end
      entry.delete(:stale) if entry[:stale].nil?
      entry[:popularity] = (existing && existing[:popularity]) || Concurrent::AtomicFixnum.new
      @stash[:queries][pure][key] = entry
    end
  end

  def immutable(value)
    case value
    when Array
      value.map { |item| immutable(item) }.freeze
    when Hash
      value.to_h { |key, item| [immutable(key), immutable(item)] }.freeze
    when String
      value.dup.freeze
    else
      value
    end
  end

  # Bump popularity and last-used time of a cached entry.
  #
  # This runs without the exclusive write lock: popularity is a
  # +Concurrent::AtomicFixnum+ and +used+ is a plain assignment of an
  # immutable value, neither of which mutates the structure of the
  # +@stash[:queries]+ tree. Keeping it off the writer lock means a
  # read-only workload never serializes through the writer (see #414).
  #
  # @return [void]
  def bump(pure, params)
    entry = @stash.dig(:queries, pure, params)
    return unless entry
    (entry[:popularity] ||= Concurrent::AtomicFixnum.new).increment
    entry[:used] = Time.now
  end

  # Calculate total number of cached query results.
  #
  # @return [Integer] Total count of cached query results
  def cached
    @entrance.with_read_lock do
      @stash[:queries].values.sum { |kk| kk.values.size }
    end
  end

  # Estimate the total heap footprint, in bytes, of everything held in
  # +@stash[:queries]+.
  #
  # The count of cached entries alone is misleading: a single query with many
  # parameter combinations keeps a distinct +PG::Result+ per combination, and
  # the +cap+ limits the number of entries, not their weight. This gauge sums
  # +ObjectSpace.memsize_of+ over each cached entry and its +:ret+, +:params+,
  # and key strings, so an operator can tell whether the cache is about to
  # exhaust memory. +Marshal+ is not an option here since neither +PG::Result+
  # nor +Concurrent::AtomicFixnum+ is marshallable.
  #
  # The result is approximate: +memsize_of+ is shallow, so nested contents
  # (rows inside a +PG::Result+) are only partially accounted for. A rough
  # order of magnitude is enough.
  #
  # @return [Integer] Approximate total bytes of RAM held by the cache
  def footprint
    @entrance.with_read_lock do
      @stash[:queries].sum do |q, kk|
        ObjectSpace.memsize_of(q) +
          kk.sum do |params, entry|
            [params, entry, entry[:ret], entry[:params]].sum { |o| ObjectSpace.memsize_of(o) }
          end
      end
    end
  end

  # Discover ON DELETE CASCADE / ON UPDATE CASCADE foreign keys so that a
  # modify on the parent table also invalidates cached queries on children.
  def cascade!
    direct = Hash.new { |h, k| h[k] = [] }
    @pool.exec(<<~SQL).each { |r| direct[r['parent']] << r['child'] }
      SELECT tc.table_name AS child, ccu.table_name AS parent
      FROM information_schema.table_constraints tc
      JOIN information_schema.referential_constraints rc
        ON tc.constraint_name = rc.constraint_name
        AND tc.table_schema = rc.constraint_schema
      JOIN information_schema.constraint_column_usage ccu
        ON ccu.constraint_name = tc.constraint_name
        AND ccu.table_schema = tc.table_schema
      WHERE tc.constraint_type = 'FOREIGN KEY'
        AND (rc.delete_rule = 'CASCADE' OR rc.update_rule = 'CASCADE')
        AND tc.table_schema NOT IN ('pg_catalog', 'information_schema')
    SQL
    @cascades = direct.keys.to_h { |p| [p, transitive(p, direct, []).uniq] }
  end

  def transitive(parent, direct, seen)
    return [] if seen.include?(parent)
    seen << parent
    direct[parent].flat_map { |c| [c] + transitive(c, direct, seen) }
  end

  # Launch background tasks for cache management.
  #
  # @return [nil]
  def launch!
    @tpool = Concurrent::FixedThreadPool.new(@threads)
    capper! if @capping
    retiree! if @retirement
    refiller! if @refill
  end

  def capper!
    Concurrent::TimerTask.execute(execution_interval: @capping, executor: @tpool) do
      loop do
        break if cached <= @cap
        @entrance.with_write_lock do
          @stash[:queries].each_key do |q|
            m = @stash[:queries][q].values.map { |h| h[:used] }.min
            next unless m
            @stash[:queries][q].delete_if { |_, h| h[:used] == m }
            evict(q) if @stash[:queries][q].empty?
          end
        end
      end
    rescue StandardError => e
      @loog.warn("Stash capper crashed: #{e.class}: #{e.message}")
    end
  end

  def retiree!
    Concurrent::TimerTask.execute(execution_interval: @retirement, executor: @tpool) do
      @entrance.with_write_lock do
        @stash[:queries].each_key do |q|
          @stash[:queries][q].delete_if { |_, h| h[:used] < Time.now - @retire }
          evict(q) if @stash[:queries][q].empty?
        end
      end
    rescue StandardError => e
      @loog.warn("Stash retiree crashed: #{e.class}: #{e.message}")
    end
  end

  def refiller!
    Concurrent::TimerTask.execute(execution_interval: @refill, executor: @tpool) do
      ranked.each { |q| replenish(q) }
    rescue StandardError => e
      @loog.warn("Stash refiller crashed: #{e.class}: #{e.message}")
    end
  end

  def evict(query)
    @stash[:queries].delete(query)
    @stash[:tables].each_value { |list| list.delete(query) }
    @stash[:tables].delete_if { |_, list| list.empty? }
  end

  def ranked
    qq =
      @entrance.with_write_lock do
        @stash[:queries]
          .map { |k, v| [k, v.values.sum { |vv| vv[:popularity]&.value || 0 }, v.values.any? { |vv| vv[:stale] }] }
      end
    qq.select { _1[2] }.sort_by { -_1[1] }.map { _1[0] }
  end

  def replenish(query)
    tables = query.scan(READS_RE).flatten
    tables.uniq!
    pinned = nil
    snapshot =
      @entrance.with_read_lock do
        pinned = tables.to_h { |t| [t, @stash[:table_mod][t]] }
        @stash[:queries][query]&.filter_map do |k, h|
          next unless h[:stale]
          next if h[:stale] > Time.now - @delay
          [k, h[:params], h[:result], h[:stale]]
        end
      end
    return unless snapshot
    snapshot.each do |k, params, result, mark|
      next if @tpool.queue_length >= @maxqueue
      @tpool.post do
        ret = @pool.exec(query, params, result)
        @entrance.with_write_lock do
          h = @stash[:queries][query]&.dig(k)
          next unless h
          next unless h[:stale] == mark
          next if pinned.any? { |t, m| @stash[:table_mod][t] != m }
          next if tables.any? { |t| @stash[:table_inflight][t].value.positive? }
          h[:ret] = ret
          h.delete(:stale)
        end
      end
    end
  end
end
