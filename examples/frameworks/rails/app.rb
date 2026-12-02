# A minimal Rails application: Rails.cache on the Redis cache store, Kredis,
# and an Action Cable server on the Redis adapter. The scenario loads it to
# use the cache and Kredis, and starts it twice under Puma as two Action
# Cable servers (SERVER_NAME tells them apart).
require "rails"
require "action_controller/railtie"
require "action_cable/engine"
require "kredis"

class E2EApp < Rails::Application
  config.root = __dir__
  config.load_defaults 8.1
  config.eager_load = false
  config.secret_key_base = "e2e" * 32
  config.logger = ActiveSupport::Logger.new($stdout)
  config.log_level = :warn
  config.hosts.clear

  config.cache_store = :redis_cache_store, {
    url: ENV.fetch("REDIS_URL"),
    namespace: "e2e-cache",
    pool: {size: 5, timeout: 5}
  }

  # The scenario's WebSocket client has no browser Origin to check.
  config.action_cable.disable_request_forgery_protection = true
  config.action_cable.mount_path = nil
end

module ApplicationCable
  class Connection < ActionCable::Connection::Base
    identified_by :user

    def connect
      self.user = request.params[:user].presence || reject_unauthorized_connection
    end
  end

  class Channel < ActionCable::Channel::Base
  end
end

class ChatChannel < ApplicationCable::Channel
  def subscribed
    return reject if params[:room].blank?
    stream_from "room:#{params[:room]}"
  end

  def speak(data)
    ActionCable.server.broadcast("room:#{params[:room]}",
      {"from" => user, "text" => data["text"], "via" => ENV["SERVER_NAME"]})
  end
end

class BroadcastsController < ActionController::API
  def create
    ActionCable.server.broadcast("room:#{params[:room]}",
      {"text" => params[:text], "via" => ENV["SERVER_NAME"]})
    head :no_content
  end

  def disconnect
    ActionCable.server.remote_connections.where(user: params[:user]).disconnect(reconnect: false)
    head :no_content
  end
end

Rails.application.initialize!

Rails.application.routes.draw do
  mount ActionCable.server => "/cable"
  post "/broadcast" => "broadcasts#create"
  post "/disconnect" => "broadcasts#disconnect"
end
