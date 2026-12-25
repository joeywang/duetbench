require 'active_support'
require 'active_support/notifications'

class DuetSampler
  def initialize(sql:, routes:, limit: 1000)
    raise ArgumentError unless limit.is_a?(Integer) && limit.between?(1, 10000)
    @sql, @routes, @limit = sql, routes, limit
    @lock = Mutex.new
    @streams = { sql: [], web: [] }
    @dropped = Hash.new(0)
    @subscriptions = []
  end

  def start
    return self unless @subscriptions.empty?
    subscribe('sql.active_record', :sql) do |data|
      @sql[data[:sql]] unless data[:cached]
    end
    subscribe('process_action.action_controller', :web) do |data|
      if data[:method] == 'GET' && (200..299).cover?(data[:status])
        name = @routes[[data[:controller], data[:action]]]
        [name, []] if name
      end
    end
    self
  end

  def stop
    @subscriptions.each { |sub| ActiveSupport::Notifications.unsubscribe(sub) }
    @subscriptions.clear
  end

  def stats(kind)
    @lock.synchronize do
      { captured: @streams.fetch(kind).length, dropped: @dropped[kind] }
    end
  end

  def trace(kind)
    rows = @lock.synchronize { @streams.fetch(kind).dup }.sort_by(&:first)
    rows.each_with_index.map do |(time, operation, args), index|
      { id: index + 1, offset_ms: ((time - rows.first.first) * 1000).round,
        operation: operation, args: args }
    end
  end

  private

  def subscribe(event, kind, &lookup)
    @subscriptions << ActiveSupport::Notifications.monotonic_subscribe(event) do |_, time, _, _, data|
      next if data[:exception] || data[:exception_object]
      entry = lookup.call(data)
      next unless entry
      @lock.synchronize do
        rows = @streams.fetch(kind)
        if rows.length < @limit
          rows << [time, *entry]
        else
          @dropped[kind] += 1
        end
      end
    end
  end
end
