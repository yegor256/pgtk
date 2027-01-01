# frozen_string_literal: true

# SPDX-FileCopyrightText: Copyright (c) 2019-2026 Yegor Bugayenko
# SPDX-License-Identifier: MIT

require 'rake'
require 'tmpdir'
require 'yaml'
require_relative '../lib/pgtk/pgsql_task'
require_relative 'test__helper'

# Pgsql rake task test.
# Author:: Yegor Bugayenko (yegor256@gmail.com)
# Copyright:: Copyright (c) 2017-2026 Yegor Bugayenko
# License:: MIT
class TestPgsqlTask < Pgtk::Test
  def test_basic
    Dir.mktmpdir do |dir|
      Pgtk::PgsqlTask.new(:p2) do |t|
        t.dir = File.join(dir, 'pgsql')
        t.user = 'hello'
        t.password = 'A B C привет ! & | !'
        t.dbname = 'test'
        t.yaml = File.join(dir, 'cfg.yml')
        t.quiet = true
        t.config = { log_min_error_statement: 'ERROR', log_line_prefix: 'test with spaces' }
      end
      Rake::Task['p2'].invoke
      assert(YAML.load_file(File.join(dir, 'cfg.yml'))['pgsql']['url'].start_with?('jdbc:postgresql://localhost'))
      home = File.join(dir, 'pgsql')
      if File.exist?(File.join(home, 'pid'))
        assert_equal(
          File.readlines(File.join(home, 'postmaster.pid')).first.strip,
          File.read(File.join(home, 'pid')).strip
        )
      end
    end
  end

  def test_not_quiet
    Dir.mktmpdir do |dir|
      Pgtk::PgsqlTask.new(:p3) do |t|
        t.dir = File.join(dir, 'pgsql')
        t.user = 'hello'
        t.password = 'the password'
        t.dbname = 'test'
        t.yaml = File.join(dir, 'cfg.yml')
        t.quiet = true
        t.config = { log_directory: dir, logging_collector: 'on', log_statement: 'all', log_filename: 'pgsql.log' }
      end
      Rake::Task['p3'].invoke
      assert(YAML.load_file(File.join(dir, 'cfg.yml'))['pgsql']['url'].start_with?('jdbc:postgresql://localhost'))
      if File.exist?(File.join(dir, 'pid'))
        assert_path_exists(File.join(dir, 'pgsql.log'))
      elsif File.exist?(File.join(dir, 'docker-container'))
        File.read(File.join(dir, 'docker-container')).then do |container|
          assert_equal('ok', qbash("docker exec #{container} bash -c \"test -f #{dir}/pgsql.log && echo 'ok'\""))
        end
      end
    end
  end

  def test_docker
    Dir.mktmpdir do |dir|
      Pgtk::PgsqlTask.new(:pgsql_docker) do |t|
        t.dir = File.join(dir, 'pgsql')
        t.user = 'user'
        t.password = 'pass'
        t.dbname = 'db'
        t.yaml = File.join(dir, 'config.yml')
        t.quiet = true
        t.docker = :always
        t.config = { log_min_error_statement: 'ERROR' }
      end
      Rake::Task['pgsql_docker'].invoke
      assert(YAML.load_file(File.join(dir, 'config.yml'))['pgsql']['url'].start_with?('jdbc:postgresql://localhost'))
      assert_match(
        'true',
        qbash(
          "docker inspect --format=\"{{.State.Running}}\" #{File.read(
            File.join(
              dir, 'pgsql',
              'docker-container'
            )
          ).strip}"
        )
      )
    end
  end

  def test_readme_configures_a_task_that_exists
    snippet = File.read(File.join(__dir__, '../README.md'))[/```ruby[^`]*Pgtk::PgsqlTask[^`]*```/m]
    refute_nil(snippet, 'the README must show how to configure the task')
    setters = snippet.scan(/^\s*t\.([a-z_]+)\s*=/)
    refute_empty(setters, snippet)
    setters.each do |(setter)|
      assert(
        Pgtk::PgsqlTask.public_method_defined?(:"#{setter}="),
        "the README sets t.#{setter}, which Pgtk::PgsqlTask does not accept"
      )
    end
  end
end
