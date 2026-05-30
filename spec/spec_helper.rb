# frozen_string_literal: true

# Pure-stdlib broker: put lib/ on the load path ourselves (no gemspec).
$LOAD_PATH.unshift File.expand_path("../lib", __dir__)

require "rabbit_core"

Dir[File.expand_path("support/**/*.rb", __dir__)].sort.each { |f| require f }

# Golden-byte fixtures are written as hex (captured from amq-protocol in
# reference/dump_frames.rb). `bytes "01 ce"` -> binary String, spaces ignored.
module HexBytes
  def bytes(hex)
    [hex.gsub(/\s+/, "")].pack("H*").b
  end
end

RSpec.configure do |config|
  config.include HexBytes
  config.expect_with(:rspec) { |c| c.syntax = :expect }
  config.disable_monkey_patching!
  config.order = :random
  Kernel.srand config.seed
end
