# Run with bundle exec ruby in the pinned Chatwoot image, working directory /app.
# All database and child operations are synthetic; no PG connection or Rails task.
require 'minitest/autorun'
require 'stringio'
require_relative '../scripts/prepare_guard'

class PrepareGuardTest < Minitest::Test
  class Database
    attr_reader :queries, :closed
    def initialize(mode)
      @mode, @queries = mode, []
    end
    def exec(sql)
      @queries << sql
      raise 'synthetic private exception' if @mode == :query_failure
      case sql
      when WppPrepareGuard::LOCK_SQL
        [{ 'locked' => @mode == :locked ? 'f' : 't' }]
      when /AS supported/
        [{ 'supported' => @mode == :unsupported_schema ? 'f' : 't' }]
      when WppPrepareGuard::SCHEMAS_SQL
        @mode == :other_schema ? [{ 'nspname' => 'restored' }] : []
      when WppPrepareGuard::OBJECTS_SQL
        case @mode
        when :empty, :extras then []
        when :missing then [{ 'nspname' => 'public', 'relname' => 'accounts', 'relkind' => 'r' }]
        else
          %w[ar_internal_metadata schema_migrations].map do |name|
            { 'nspname' => 'public', 'relname' => name, 'relkind' => @mode == :view ? 'v' : 'r' }
          end
        end
      when /AS present/
        [{ 'present' => @mode == :extras ? 't' : 'f' }]
      when /SELECT key, value/
        rows = [{ 'key' => 'environment', 'value' => 'production' }]
        case @mode
        when :ambiguous then rows * 2
        when :wrong_environment then [{ 'key' => 'environment', 'value' => 'test' }]
        else rows
        end
      when /SELECT version/
        case @mode
        when :no_versions then []
        when :bad_version then [{ 'version' => 'bad' }]
        else [{ 'version' => '20260101000000' }]
        end
      else []
      end
    end
    def finished?; false; end
    def close; @closed = true; end
  end

  def execute(mode, child_status = 0)
    db = Database.new(mode)
    calls = 0
    diagnostic = StringIO.new
    status = WppPrepareGuard.run(configuration: -> { {} }, connect: ->(_) { db },
      runner: -> {
        assert_equal false, !!db.closed
        assert_equal 'COMMIT', db.queries.last
        assert_equal WppPrepareGuard::LOCK_SQL, db.queries.first
        refute db.queries.any? { |q| q.include?('advisory_unlock') }
        calls += 1
        child_status
      }, diagnostic: diagnostic)
    assert db.closed
    refute_includes diagnostic.string, 'private exception'
    [status, calls]
  end

  def test_pinned_default_statement_timeout_and_schema_redirection
    config = { adapter: 'postgresql', database: 'synthetic', host: 'example.invalid',
               username: 'synthetic', password: 'synthetic', variables: { 'statement_timeout' => '14s' } }
    WppPrepareGuard.validate_config!(config)
    assert_raises(WppPrepareGuard::Denied) do
      WppPrepareGuard.validate_config!(config.merge(variables: { 'search_path' => 'public' }))
    end
    assert_raises(WppPrepareGuard::Denied) do
      WppPrepareGuard.validate_config!(config.merge(schema_search_path: 'other'))
    end
  end

  def test_empty_and_prepared_allow_once
    [:empty, :prepared].each { |mode| assert_equal [0, 1], execute(mode) }
  end

  def test_rejected_states_never_invoke_upstream
    [:missing, :query_failure, :locked, :unsupported_schema, :other_schema, :extras, :view,
     :ambiguous, :wrong_environment, :no_versions, :bad_version].each do |mode|
      assert_equal [1, 0], execute(mode), mode.to_s
    end
  end

  def test_child_failure_propagates
    assert_equal [37, 1], execute(:prepared, 37)
  end

  def test_connection_and_configuration_failures_are_sanitized
    [:configuration, :connection].each do |stage|
      output = StringIO.new
      status = WppPrepareGuard.run(
        configuration: -> { raise 'private' if stage == :configuration; {} },
        connect: ->(_) { raise 'private' }, runner: -> { flunk 'upstream called' }, diagnostic: output)
      assert_equal 1, status
      refute_includes output.string, 'private'
    end
  end
end
