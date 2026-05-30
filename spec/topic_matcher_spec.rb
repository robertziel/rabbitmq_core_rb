# frozen_string_literal: true

# Topic routing: words are dot-separated; '*' matches exactly one word, '#'
# matches zero or more words. These are RabbitMQ's exact semantics (and its
# identity as a broker), so they get their own thorough spec.
RSpec.describe RabbitCore::TopicMatcher do
  def match?(pattern, key) = described_class.match?(pattern, key)

  it "matches an exact key with no wildcards" do
    expect(match?("quick.orange.rabbit", "quick.orange.rabbit")).to be true
    expect(match?("quick.orange.rabbit", "quick.orange.fox")).to be false
  end

  describe "'*' matches exactly one word" do
    it { expect(match?("*.orange.*", "quick.orange.rabbit")).to be true }
    it { expect(match?("*.*.rabbit", "quick.brown.rabbit")).to be true }
    it { expect(match?("*.orange.*", "quick.orange.new.rabbit")).to be false } # too many words
    it { expect(match?("*", "quick")).to be true }
    it { expect(match?("*", "quick.orange")).to be false }
    it { expect(match?("*", "")).to be false } # one word required
  end

  describe "'#' matches zero or more words" do
    it { expect(match?("lazy.#", "lazy.brown.fox")).to be true }
    it { expect(match?("lazy.#", "lazy.pig")).to be true }
    it { expect(match?("lazy.#", "lazy")).to be true }       # zero trailing words
    it { expect(match?("#", "quick.orange.rabbit")).to be true }
    it { expect(match?("#", "")).to be true }                # matches the empty key
    it { expect(match?("quick.#.rabbit", "quick.orange.male.rabbit")).to be true }
    it { expect(match?("quick.#.rabbit", "quick.rabbit")).to be true }
    it { expect(match?("#.rabbit", "rabbit")).to be true }
  end

  it "combines '*' and '#'" do
    expect(match?("*.orange.#", "quick.orange")).to be true
    expect(match?("*.orange.#", "quick.orange.male.rabbit")).to be true
    expect(match?("*.orange.#", "lazy.brown.fox")).to be false
  end
end
