# frozen_string_literal: true

source "https://rubygems.org"

gemspec

gem "rake"
gem "zeitwerk", "~> 2.8.0"

group :test do
  gem "connection_pool"
  gem "ostruct"
  gem "minitest"
  gem "mocha"
  # Coverage runs only on Ruby 4.1, so SimpleCov may drop support for older versions we test on
  gem "simplecov", install_if: -> { RUBY_ENGINE == "ruby" && RUBY_VERSION.start_with?("4.1.") }
  gem "warning"
end
