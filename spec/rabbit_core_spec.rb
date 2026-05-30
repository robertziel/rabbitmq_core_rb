# frozen_string_literal: true

RSpec.describe RabbitCore do
  it "has a version number" do
    expect(RabbitCore::VERSION).to match(/\A\d+\.\d+\.\d+\z/)
  end
end
