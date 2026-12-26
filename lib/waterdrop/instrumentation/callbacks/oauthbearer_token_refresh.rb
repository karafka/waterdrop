# frozen_string_literal: true

module WaterDrop
  module Instrumentation
    module Callbacks
      # Callback that is triggered when oauth token needs to be refreshed.
      class OauthbearerTokenRefresh
        # @param bearer [Rdkafka::Producer] given rdkafka instance. It is needed as
        #   we need to have a reference to call `#oauthbearer_set_token` or
        #   `#oauthbearer_set_token_failure` upon the event.
        # @param monitor [WaterDrop::Instrumentation::Monitor] monitor we are using
        # @param logger [Object] logger we use as a last resort when reporting on the monitor
        #   fails
        def initialize(bearer, monitor, logger)
          @bearer = bearer
          @monitor = monitor
          @logger = logger
        end

        # Upon receiving of this event, user is required to invoke either `#oauthbearer_set_token`
        # or `#oauthbearer_set_token_failure` on the `event[:bearer]` depending whether token
        # obtaining was successful or not.
        #
        # Please refer to WaterDrop and Karafka documentation or `Rdkafka::Helpers::OAuth`
        # documentation directly for exact parameters of those methods.
        #
        # @param _rd_config [Rdkafka::Config]
        # @param bearer_name [String] name of the bearer for which we refresh
        def call(_rd_config, bearer_name)
          return unless @bearer.name == bearer_name

          @monitor.instrument(
            "oauthbearer.token_refresh",
            bearer: @bearer,
            caller: self
          )
        # This runs from the rdkafka thread, thus we want to safe-guard it and prevent absolute
        # crashes even if the instrumentation code fails. If it would bubble-up, it could crash
        # the rdkafka background thread
        rescue => e
          @monitor.instrument(
            "error.occurred",
            caller: self,
            error: e,
            producer_id: @producer_id,
            type: "callbacks.oauthbearer_token_refresh.error"
          )

          # librdkafka will not request another token until the current refresh is resolved, so
          # report the failure and it asks again in about 10 seconds instead of never asking
          # again. The reason is the error class: librdkafka refuses empty strings and strings
          # with a NUL byte, and the published event already carries the message. A failure
          # reported after the listener already set a token keeps that token but schedules a
          # new refresh and reports an authentication error, repeating while the listener keeps
          # raising.

          # karafka-rdkafka 0.32.3 close holds the lock this call needs while it joins this
          # thread, so reporting to a closing client would hang the shutdown; such a client
          # needs no new token anyway. karafka-rdkafka 0.32.4 joins before it takes the lock,
          # so there the call is only pointless.
          return if @bearer.closed?

          # An error from reporting the failure is published too. If that publish fails, the
          # logger is the last resort, and an error from it must not bubble up either: it would
          # crash the rdkafka background thread.
          begin
            @bearer.oauthbearer_set_token_failure(e.class.to_s)
          rescue => e
            begin
              @monitor.instrument(
                "error.occurred",
                caller: self,
                error: e,
                producer_id: @producer_id,
                type: "callbacks.oauthbearer_set_token_failure.error"
              )
            rescue => e
              # The logger is the last resort: the monitor just failed on this error. Its own
              # error has nothing left to report to, so it stays here.
              begin
                @logger.error(
                  "Could not publish the error from reporting the OAUTHBEARER token refresh " \
                  "failure (#{e.class}: #{e.message})"
                )
              rescue
                nil
              end
            end
          end
        end
      end
    end
  end
end
