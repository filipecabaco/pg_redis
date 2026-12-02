FROM ruby:4.0.10-slim-bookworm

RUN apt-get update \
 && apt-get install -y --no-install-recommends build-essential \
 && rm -rf /var/lib/apt/lists/*

WORKDIR /app
COPY Gemfile Gemfile.lock ./
RUN bundle config set --local frozen true && bundle install --jobs 4

COPY *.rb ./
CMD ["bundle", "exec", "ruby", "scenario.rb"]
