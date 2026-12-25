require 'active_support'
require 'active_support/notifications'
require 'minitest/autorun'
require_relative 'sampler'

class SampleTest < Minitest::Test
  def test_capture
    sampler = DuetSampler.new(sql: { 'SELECT ?' => ['lookup', [5]] },
                              routes: { ['HomeController', 'index'] => 'home' }, limit: 2)
    sampler.start
    3.times do
      ActiveSupport::Notifications.instrument('sql.active_record', sql: 'SELECT private')
      ActiveSupport::Notifications.instrument('sql.active_record', sql: 'SELECT ?', cached: true)
      ActiveSupport::Notifications.instrument('sql.active_record', sql: 'SELECT ?', binds: ['private'])
      %w[POST GET].each do |method|
        ActiveSupport::Notifications.instrument('process_action.action_controller', method: method,
          controller: 'HomeController', action: 'index', params: { name: 'private' }, status: 200)
      end
    end
    sampler.stop
    assert_equal [[5], [5]], sampler.trace(:sql).map { |e| e[:args] }
    assert_equal %w[home home], sampler.trace(:web).map { |e| e[:operation] }
    refute_includes sampler.trace(:sql).to_s + sampler.trace(:web).to_s, 'private'
  end
end
