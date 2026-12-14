# frozen_string_literal: true

# No Rails environment initialization: it can run initializers that write data.
module WppPrepareGuard
  class Denied < StandardError; end
  LOCK_SQL = 'SELECT pg_catalog.pg_try_advisory_lock(1464881219, 1) AS locked'
  OBJECTS_SQL = <<~SQL
    SELECT n.nspname, c.relname, c.relkind
    FROM pg_catalog.pg_class c
    JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
    WHERE n.nspname <> 'information_schema' AND n.nspname !~ '^pg_'
    ORDER BY n.nspname, c.relname
  SQL
  SCHEMAS_SQL = <<~SQL
    SELECT nspname FROM pg_catalog.pg_namespace
    WHERE nspname <> 'information_schema' AND nspname !~ '^pg_' AND nspname <> 'public'
  SQL

  ALLOWED_CONFIG = %i[adapter database username password host port encoding pool checkout_timeout
                      reaping_frequency prepared_statements advisory_locks variables schema_search_path
                      migrations_paths database_tasks schema_dump].freeze

  def self.validate_config!(config)
    raise Denied unless (config.keys - ALLOWED_CONFIG).empty?
    raise Denied unless config[:adapter] == 'postgresql' && config[:database].is_a?(String) && !config[:database].empty?
    raise Denied if config[:database_tasks] == false || config[:schema_dump] == false
    raise Denied unless [nil, 'public'].include?(config[:schema_search_path])
    # The pinned database.yml always sets statement_timeout; it cannot redirect schema or database.
    variables = config[:variables] || {}
    raise Denied unless variables.is_a?(Hash) && (variables.keys.map(&:to_s) - ['statement_timeout']).empty?
    raise Denied unless %i[host username password].all? { |key| config[key].is_a?(String) && !config[key].empty? }
  end

  def self.configuration
    raise Denied unless ENV['RAILS_ENV'] == 'production'
    raise Denied if %w[SCHEMA DATABASE_CONFIG RAILS_DATABASES].any? { |key| ENV.key?(key) }
    require File.expand_path('config/application', Dir.pwd)
    require 'active_record'
    # Rails' own database.yml ERB and Active Record URL merge, from this image.
    ActiveRecord::Base.configurations = Rails.application.config.database_configuration
    configs = ActiveRecord::Base.configurations.configs_for(env_name: 'production', include_hidden: true)
    raise Denied unless configs.length == 1 && configs.first.name == 'primary'
    config = configs.first.configuration_hash
    validate_config!(config)
    # Do not inherit libpq defaults that Rails might consume differently.
    raise Denied if ENV.keys.any? { |key| key.start_with?('PG') }
    { host: config[:host], port: config[:port] || 5432, dbname: config[:database],
      user: config[:username], password: config[:password], connect_timeout: 5,
      options: '-c default_transaction_read_only=on -c statement_timeout=5000 -c lock_timeout=5000 -c search_path=public' }
  end

  def self.check(db)
    raise Denied unless db.exec(LOCK_SQL).to_a == [{ 'locked' => 't' }]
    # The session lock stays held across inspection and the entire child lifetime.
    db.exec('BEGIN READ ONLY ISOLATION LEVEL REPEATABLE READ')
    raise Denied unless db.exec("SELECT current_schema() = 'public' AND pg_catalog.has_schema_privilege('public', 'USAGE') AS supported").to_a == [{ 'supported' => 't' }]
    raise Denied unless db.exec(SCHEMAS_SQL).to_a.empty?
    objects = db.exec(OBJECTS_SQL).to_a
    if objects.empty?
      # Relations alone do not prove emptiness (functions, types and extensions).
      extras = db.exec(<<~SQL).to_a
        SELECT EXISTS (
          SELECT 1 FROM pg_catalog.pg_proc p JOIN pg_catalog.pg_namespace n ON n.oid=p.pronamespace
          WHERE n.nspname='public'
          UNION ALL
          SELECT 1 FROM pg_catalog.pg_type t JOIN pg_catalog.pg_namespace n ON n.oid=t.typnamespace
          WHERE n.nspname='public'
          UNION ALL
          SELECT 1 FROM pg_catalog.pg_extension WHERE extname <> 'plpgsql'
          UNION ALL
          SELECT 1 FROM pg_catalog.pg_largeobject_metadata
        ) AS present
      SQL
      raise Denied unless extras == [{ 'present' => 'f' }]
    else
      %w[ar_internal_metadata schema_migrations].each do |name|
        matches = objects.select { |r| r['relname'] == name }
        raise Denied unless matches == [{ 'nspname' => 'public', 'relname' => name, 'relkind' => 'r' }]
      end
      metadata = db.exec('SELECT key, value FROM public.ar_internal_metadata ORDER BY key LIMIT 3').to_a
      raise Denied unless metadata.count { |r| r['key'] == 'environment' && r['value'] == 'production' } == 1
      raise Denied unless metadata.all? { |r| %w[environment schema_sha1].include?(r['key']) && r['value'].is_a?(String) && !r['value'].empty? }
      raise Denied unless metadata.map { |r| r['key'] }.uniq.length == metadata.length
      versions = db.exec('SELECT version FROM public.schema_migrations ORDER BY version LIMIT 10001').to_a
      raise Denied if versions.empty? || versions.length >= 10001
      raise Denied unless versions.all? { |r| r.keys == ['version'] && /\A[0-9]{14}\z/.match?(r['version'].to_s) }
      raise Denied unless versions.map { |r| r['version'] }.uniq.length == versions.length
    end
    db.exec('COMMIT')
  end

  def self.run(connect:, runner:, configuration:, diagnostic: $stderr)
    db = nil
    begin
      db = connect.call(configuration.call)
      check(db)
      runner.call
    rescue StandardError, LoadError
      diagnostic.puts('Chatwoot prepare guard refused: configuration or database state not proven safe; restore/inspect offline. No bypass supported.')
      1
    ensure
      begin
        db.close if db && !db.finished?
      rescue StandardError
        diagnostic.puts('Chatwoot prepare guard: database session cleanup failed.')
        return 1
      end
    end
  end
end

if $PROGRAM_NAME == __FILE__
  exit WppPrepareGuard.run(
    configuration: -> { WppPrepareGuard.configuration },
    connect: ->(config) { require 'pg'; PG.connect(config) },
    runner: lambda {
      pid = Process.spawn('bundle', 'exec', 'rails', 'db:chatwoot_prepare')
      %w[TERM INT HUP].each { |signal| Signal.trap(signal) { Process.kill(signal, pid) rescue nil } }
      _, status = Process.wait2(pid)
      status.exitstatus || 128 + status.termsig
    }
  )
end
