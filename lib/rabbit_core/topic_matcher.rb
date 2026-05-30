# frozen_string_literal: true

module RabbitCore
  # AMQP topic matching. A routing key and a binding pattern are dot-separated
  # word lists; '*' matches exactly one word, '#' matches zero or more.
  #
  # Recursive backtracking — simple and obviously correct over the words. (Real
  # RabbitMQ compiles bindings into a trie for speed; we favour clarity.)
  module TopicMatcher
    module_function

    def match?(pattern, routing_key)
      match_words(pattern.split("."), routing_key.split("."))
    end

    def match_words(pattern, words)
      return words.empty? if pattern.empty?

      head, *rest = pattern
      if head == "#"
        return true if rest.empty? # trailing '#' swallows the remainder

        (0..words.length).any? { |i| match_words(rest, words[i..]) }
      else
        return false if words.empty?
        return false unless head == "*" || head == words.first

        match_words(rest, words.drop(1))
      end
    end
  end
end
