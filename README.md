# Event-Sourced Rails + React Architecture

**A practical guide to building event-sourced systems with Ruby on Rails, dry-rb, and Redux.**

This document showcases architectural patterns from a production SaaS platform built on Rails 7 + React 18, demonstrating event sourcing, CQRS, immutable value objects, and functional state management across the full stack.

---

## Table of Contents

1. [System Overview](#system-overview)
2. [Backend: Event Sourcing Core](#backend-event-sourcing-core)
3. [Backend: Command Pattern](#backend-command-pattern)
4. [Backend: Immutable Value Objects with dry-rb](#backend-immutable-value-objects-with-dry-rb)
5. [Backend: Functional Nested Updates](#backend-functional-nested-updates)
6. [Backend: Anti-Corruption Layer for Webhooks](#backend-anti-corruption-layer-for-webhooks)
7. [Backend: Service Objects](#backend-service-objects)
8. [Backend: Projections (Read Models)](#backend-projections-read-models)
9. [Frontend: Redux + redux-loop + Immutable.js](#frontend-redux--redux-loop--immutablejs)
10. [Frontend: Typed Selectors](#frontend-typed-selectors)
11. [Frontend: Component Patterns](#frontend-component-patterns)
12. [Design Philosophy](#design-philosophy)

---

## System Overview

```
                     +---------+
                     |  React  |   Redux + redux-loop + Immutable.js
                     +----+----+
                          |
                     +----+----+
                     |  Rails  |   Commands -> Events -> Projections
                     +----+----+
                          |
            +-------------+-------------+
            |             |             |
       +----+----+  +----+----+  +----+----+
       |  Events |  |  Values |  | Services|
       | (store) |  | (dry-rb)|  | (HTTP)  |
       +---------+  +---------+  +---------+
```

The system treats **events as the source of truth**. All state mutations flow through commands that produce immutable events. Customer state can be reconstructed at any point in time by replaying events. Read-optimized projections serve queries without touching the event log.

---

## Backend: Event Sourcing Core

### The Type System

Everything starts with a strict type system built on `dry-types`:

```ruby
require 'dry-types'
require 'dry-struct'

module Types
  include Dry.Types

  module App
    Time = Types::Strict::Time.constructor { |s| s.to_time.utc }
    Date = Types::Strict::Date.constructor(&:to_date)
  end

  # Polymorphic type: deserializes based on `type` field
  def self.Poly(klass)
    Types.Instance(klass).constructor do |input, _type|
      (input[:type] || input['type']).constantize.new(input)
    end
  end
end
```

`Types.Poly` is the key trick: it enables **discriminated union deserialization**. When you have a collection that can contain different subtypes, you store a `type` field and the constructor handles instantiation automatically.

### Events as Value Objects

Events extend a base struct with metadata:

```ruby
module Values
  class Event < MaximusStruct
    attribute :created_at, Types::App::Time
    attribute :version, Types::Strict::Integer
    attribute :operator_id, Types::Strict::String
    attribute :operator_type, Types::Strict::String
    attribute :event_type, Types::Strict::String

    # Each event knows how to transform domain state
    def apply_to_account(account_value)
      account_value
    end

    # Events declare their own side effects
    def jobs(old_value, new_value, time, env:)
      []
    end
  end
end
```

A concrete event:

```ruby
module Values
  module Events
    module Billing
      class SubscriptionActivated < Values::Event
        attribute :plan_id, Types::Strict::String
        attribute :amount_cents, Types::Strict::Integer
        attribute :interval, Types::Strict::String.enum('monthly', 'quarterly', 'annual')

        def apply_to_account(account)
          account.merge(
            billing_status: 'active',
            current_plan_id: plan_id,
            subscription_activated_at: created_at
          )
        end

        def jobs(old_value, new_value, time, env:)
          [
            { class: SyncAnalyticsJob, arguments: [new_value.id, 'subscription_activated'] },
            { class: SendNotificationJob, arguments: [new_value.id, :welcome_active] }
          ]
        end
      end
    end
  end
end
```

### State Reconstruction

The core of event sourcing: rebuilding state by reducing events:

```ruby
class AccountUser < ApplicationRecord
  def value(time: Time.current)
    events = self.events.order(:version)
    events.reduce(Values::Account.blank(id: id)) do |account, event|
      event_value = event.to_value
      event_value.apply_to_account(account)
    end
  end

  def apply_command!(commands, operator, skip_jobs: false)
    commands = Array(commands)
    with_lock do
      current = value
      all_events = []

      commands.each do |command|
        new_events = command.apply(current)
        new_events.each { |e| current = e.apply_to_account(current) }
        all_events.concat(new_events)
      end

      all_events.each { |event| persist_event!(event, operator) }
      enqueue_jobs!(all_events, current) unless skip_jobs
    end
  end
end
```

Pessimistic locking ensures consistency under concurrent writes. Commands apply to in-memory value objects, and only the resulting events hit the database.

---

## Backend: Command Pattern

### The Base Class

Commands use metaprogramming for a clean DSL:

```ruby
module Commands
  class BaseCommand
    include ActiveModel::Validations

    attr_accessor :command_time

    define_singleton_method(:attributes) { [] }

    def self.my_attributes(*attr_names)
      define_singleton_method(:attributes) { attr_names }

      attr_names.each do |attr_name|
        define_method(attr_name) { @attributes[attr_name] }
        define_method("#{attr_name}=") { |val| @attributes[attr_name] = val }
      end
    end

    def initialize(opts = nil, **kwargs)
      combined = (opts || {}).merge(kwargs).symbolize_keys
      @attributes = combined.except(:command_time)
      @command_time = combined[:command_time]
    end

    attr_reader :attributes

    private

    def raise_deps_missing!
      raise StandardError, "Attempted to run a command with nil deps object"
    end
  end
end
```

`my_attributes` dynamically defines accessors backed by a hash, avoiding the boilerplate of `attr_accessor` while keeping attributes introspectable.

### A Concrete Command

```ruby
module Commands
  module Billing
    class ChangePlan < BaseCommand
      my_attributes :new_plan_id, :effective_date, :reason

      validates :new_plan_id, presence: true
      validates :reason, inclusion: { in: %w[upgrade downgrade renewal] }

      def apply(account)
        return [] if account.current_plan_id == new_plan_id

        [
          Values::Events::Billing::PlanChanged.new(
            old_plan_id: account.current_plan_id,
            new_plan_id: new_plan_id,
            effective_date: effective_date || Time.current,
            reason: reason
          )
        ]
      end

      # For API-exposed commands
      def self.cmd_type = 'change_plan'

      def authorized?(operator, target)
        operator.admin? || operator.id == target.id
      end

      def self.allowed_account_states
        %w[active paused]
      end
    end
  end
end
```

Commands return an array of events. They never touch the database directly. Authorization and state guards are declarative.

### Command Registry

Commands auto-register for API exposure:

```ruby
module Commands
  def self.public_cmds
    BaseCommand.descendants
      .select { |cmd| cmd.respond_to?(:cmd_type) }
      .index_by(&:cmd_type)
  end
end
```

The API controller looks up the command by `cmd_type`, validates it, checks authorization, and applies it to the target record. One endpoint serves all commands.

---

## Backend: Immutable Value Objects with dry-rb

### The Struct Hierarchy

```ruby
module Values
  class MaximusStruct < Dry::Struct
    include UpdateHelpers
    include StructAttributeExtensions

    transform_keys(&:to_sym)
  end

  # Automatically stamps `type` for polymorphic deserialization
  class SerializableStruct < MaximusStruct
    def self.inherited(subclass)
      super
      subclass.class_eval do
        attribute :type, Types::Strict::String.default(name).enum(name)
      end
    end
  end
end
```

`SerializableStruct` is the trick that makes polymorphism work: when a subclass is defined, it automatically gets a `type` attribute defaulting to its own class name. Combined with `Types.Poly`, this enables transparent serialization/deserialization of heterogeneous collections.

### Attribute Metadata for Privacy

```ruby
module Values
  module StructAttributeExtensions
    extend ActiveSupport::Concern

    class_methods do
      def attribute_safe(*names)
        @safe_attributes ||= []
        @safe_attributes += names
      end

      def attribute_sensitive(*names)
        @sensitive_attributes ||= []
        @sensitive_attributes += names
      end

      def attribute_external(*names)
        @external_attributes ||= []
        @external_attributes += names
      end
    end
  end
end
```

Usage:

```ruby
class AccountProfile < Values::MaximusStruct
  attribute :user_id, Types::Strict::String
  attribute :full_name, Types::Strict::String
  attribute :email, Types::Strict::String
  attribute :phone, Types::Strict::String.optional

  attribute_external :user_id
  attribute_sensitive :full_name, :email, :phone
end
```

This metadata drives anonymization pipelines, audit logging, and data export compliance without cluttering the domain model.

---

## Backend: Functional Nested Updates

The deepest pattern: immutable updates on nested structs using path-based navigation.

```ruby
module Values
  module UpdateHelpers
    include Kernel
    extend ActiveSupport::Concern

    class CoolArray
      def initialize(array)
        @array = array
      end

      def merge_in(path, attrs)
        if path.empty?
          @array + [attrs]
        else
          first = path.first.to_proc
          @array.map { |e| first.call(e) ? e.merge_in(path.drop(1), attrs) : e }
        end
      end

      def update_in(path, &block)
        if path.empty?
          block.call(self)
        else
          first = path.first.to_proc
          @array.map { |e| first.call(e) ? e.update_in(path.drop(1), &block) : e }
        end
      end

      def remove_in(path)
        raise StandardError, 'unintended use' if path.empty?

        if path.size == 1
          @array.reject(&path.first)
        else
          first = path.first.to_proc
          @array.map { |e| first.call(e) ? e.remove_in(path.drop(1)) : e }
        end
      end

      def respond_to_missing?(meth, *)
        @array.respond_to?(meth)
      end

      def method_missing(meth, *args, &block)
        if @array.respond_to?(meth)
          x = @array.send(meth, *args, &block)
          x.is_a?(Array) ? CoolArray.new(x) : x
        else
          super
        end
      end
    end

    def merge(attrs)
      self.class.new(self.attributes.merge(attrs))
    end

    def merge_in(path, attrs)
      if path.empty?
        merge(attrs)
      else
        first = path.first
        part = first.to_proc.call(self)
        part = CoolArray.new(part) if part.is_a?(Array)
        raise StandardError, "nil at #{path} when updating #{self}" if part.nil?
        new_val = part.merge_in(path.drop(1), attrs)
        merge(first => new_val)
      end
    end

    def update_in(path, &block)
      if path.empty?
        block.call(self)
      else
        first = path.first
        next_hop = first.to_proc.call(self)
        next_hop = CoolArray.new(next_hop) if next_hop.is_a?(Array)
        new_val = next_hop.update_in(path.drop(1), &block)
        merge(first => new_val)
      end
    end
  end
end
```

This enables expressive deeply-nested immutable updates:

```ruby
# Update a specific order inside a specific subscription
account.merge_in(
  [:subscriptions, ->(s) { s.id == sub_id }, :orders, ->(o) { o.id == order_id }],
  { status: 'shipped', shipped_at: Time.current }
)

# Remove an item from a nested array
account.remove_in(
  [:subscriptions, ->(s) { s.id == sub_id }, :items, ->(i) { i.sku == old_sku }]
)

# Transform with a block
account.update_in([:billing, :credits]) do |credits|
  credits + adjustment_amount
end
```

Procs in the path act as predicates on array elements. The recursive descent handles structs and arrays uniformly. `CoolArray` wraps Ruby arrays to give them the same `merge_in`/`update_in`/`remove_in` interface as structs, making the recursion seamless.

---

## Backend: Anti-Corruption Layer for Webhooks

External webhooks hit an **Action** layer that translates foreign data into domain commands:

```ruby
module Actions
  module ExternalSource
    class Base
      class ExternalSourceError < StandardError; end

      def initialize(raw_api_data:, app_service: Services::AppService.new)
        @app_service = app_service
        @raw_api_data = raw_api_data
      end

      protected

      attr_reader :raw_api_data, :app_service

      def log_action_started(message: nil, additional_data: {})
        log_action(:info, 'started', message || "#{self.class.name} started", additional_data)
      end

      def log_action_completed(message: nil, additional_data: {})
        log_action(:info, 'completed', message || "#{self.class.name} completed", additional_data)
      end

      def log_action_failed(error:, message: nil, additional_data: {})
        log_action(:error, 'failed', message || "#{self.class.name}: failed: #{error.message}", additional_data)
      end

      private

      def log_action(level, status, message, additional_data = {})
        Rails.logger.public_send(level, {
          app_message_category: 'external_source_webhook',
          message: message,
          status: status,
          klass: self.class.name,
          raw_api_data_id: raw_api_data.id
        }.merge(additional_data))
      end
    end
  end
end
```

A concrete action:

```ruby
module Actions
  module PaymentProvider
    class PaymentReceived < Actions::ExternalSource::Base
      def call!
        return if raw_api_data.processed?

        log_action_started

        ActiveRecord::Base.transaction do
          account = find_account!
          payment_data = extract_payment(raw_api_data.body)

          app_service.apply_commands!(
            account,
            Commands::Billing::RecordPayment.new(
              amount_cents: payment_data[:amount],
              provider_reference: payment_data[:reference],
              paid_at: payment_data[:timestamp]
            )
          )

          raw_api_data.processed!
        end

        log_action_completed
      rescue ActiveRecord::RecordInvalid => e
        raw_api_data.failed!
        log_action_failed(error: e)
        raise e
      end
    end
  end
end
```

The pattern:
1. Raw webhook data is stored first (never lost)
2. Actions validate and transform foreign schemas
3. Domain commands handle business logic
4. Transaction wraps the entire flow
5. Status tracking prevents reprocessing

---

## Backend: Service Objects

External API integrations use a shared HTTP client mixin:

```ruby
module Services
  module HttpApiService
    extend ActiveSupport::Concern

    included do
      def connection
        @connection ||= Faraday.new(url: base_url) do |f|
          f.request :retry, max: 10, interval: 0.5, backoff_factor: 2
          f.options.timeout = 60
          f.headers = common_headers
        end
      end
    end

    def get(path, params = {})
      response = connection.get(path, params)
      check_http_response!(response, path, :get)
      response
    end

    def post(path, body = {})
      response = connection.post(path) { |req| req.body = body.to_json }
      check_http_response!(response, path, :post)
      response
    end

    private

    def check_http_response!(response, endpoint, method)
      return if response.success?
      raise HttpError.new(
        "#{service_name} #{method.upcase} #{endpoint} failed: #{response.status}",
        status: response.status,
        body: response.body
      )
    end
  end
end
```

A concrete service:

```ruby
module Services
  class NotificationService
    include HttpApiService

    def service_name = 'notifications'
    def base_url = ENV.fetch('NOTIFICATION_SERVICE_URL')

    def common_headers
      { 'Authorization' => "Bearer #{api_key}", 'Content-Type' => 'application/json' }
    end

    def send_notification(user_id:, template:, params: {})
      post('/v1/notifications', {
        user_id: user_id,
        template: template,
        params: params
      })
    end

    private

    def api_key = ENV.fetch('NOTIFICATION_API_KEY')
  end
end
```

Services are testable via fakes:

```ruby
class FakeNotificationService
  attr_reader :sent_notifications

  def initialize
    @sent_notifications = []
  end

  def send_notification(user_id:, template:, params: {})
    @sent_notifications << { user_id:, template:, params: }
    OpenStruct.new(success?: true, status: 200)
  end
end
```

---

## Backend: Projections (Read Models)

Projections are cached materializations of event-sourced state, optimized for queries:

```ruby
class AccountProjection < ApplicationRecord
  belongs_to :account_user

  scope :stale, -> { where('code_version < ? OR user_version < account_users.version', CURRENT_CODE_VERSION) }

  def value(time: Time.current)
    if fresh?
      deserialize_body
    else
      sync!(time)
    end
  end

  def sync!(time = Time.current)
    new_value = account_user.value(time: time)
    update!(
      body: new_value.to_h,
      code_version: CURRENT_CODE_VERSION,
      user_version: account_user.version,
      synced_at: time
    )
    new_value
  end

  def fresh?
    code_version == CURRENT_CODE_VERSION && user_version == account_user.version
  end
end
```

Projections enable:
- Fast reads without replaying events
- Background sync when code changes (new projection logic)
- Staleness detection via version comparison
- Targeted rebuilds for specific record subsets

---

## Frontend: Redux + redux-loop + Immutable.js

### Store Setup

The frontend combines Rematch (a Redux framework) with redux-loop for side effects:

```typescript
import { init, RematchRootState } from '@rematch/core';
import { install } from 'redux-loop';
import loadingPlugin from '@rematch/loading';
import { fromJS } from 'immutable';
import { mapValues } from 'lodash';

export function configureStore(history: History, initialState = {}) {
  return init({
    models: { admin, account },
    plugins: [loadingPlugin()],
    redux: {
      initialState: mapValues(initialState, (a) => fromJS(a)),
      reducers: createRootReducer(history),
      enhancers: [install()],
      middlewares: [routerMiddleware(history)],
    },
  });
}

export type RootState = RematchRootState<typeof models>;
export type AppDispatch = /* typed dispatch with rematch effects */;
```

### Reducers with Side Effects

The key pattern: `loop()` pairs state transitions with async operations.

```typescript
import { loop, Cmd } from 'redux-loop-immutable';
import { Map, List, fromJS } from 'immutable';

const accountReducer = (state = Map(), action: AnyAction) => {
  switch (action.type) {
    case 'INIT_ACCOUNT':
      return fromJS(action.payload);

    case 'API_REQUEST_COMMAND': {
      const cmd = Cmd.run(apiRequest, {
        successActionCreator: apiRequestSuccess,
        failActionCreator: apiRequestFailure,
        args: [action.reqId, 'POST', '/api/commands', action.params, action.context],
      });
      return loop(state, cmd);
    }

    case 'API_REQUEST_SUCCESS': {
      const entities = action.json.entities || [];
      const accountEntity = entities.find((e: any) => e.entity_type === 'account');
      if (accountEntity) {
        return state
          .set('account', fromJS(accountEntity))
          .set('connectivity', 'online');
      }
      return state;
    }

    case 'POLL_ACCOUNT': {
      // Exponential backoff polling
      const nFetches = state.getIn(['goals', 'nFetches'], 0);
      const delay = Math.pow(1.5, nFetches) * 1000;
      const pollCmd = Cmd.run(
        () => new Promise((resolve) => setTimeout(resolve, delay)),
        { successActionCreator: () => fetchAccount() }
      );
      return loop(
        state.setIn(['goals', 'nFetches'], nFetches + 1),
        pollCmd
      );
    }

    default:
      return state;
  }
};
```

redux-loop keeps side effects **declarative and testable**. The reducer returns `[newState, effect]` tuples, and the middleware handles execution. No thunks, no sagas -- effects are data.

### Testing Reducers

```typescript
import { Map, fromJS } from 'immutable';
import { Cmd } from 'redux-loop';
import accountReducer from 'app/reducers/account';
import * as actions from 'app/actions/account';

describe('accountReducer', () => {
  test('command dispatches API request', () => {
    const before = Map({});
    const action = actions.apiRequestCommand({
      cmdType: 'change_plan',
      params: { new_plan_id: 'pro' },
    });

    const after = accountReducer(before, action);

    expect(after).toEqual([
      before,
      Cmd.run(apiRequest, {
        successActionCreator: apiRequestSuccess,
        failActionCreator: apiRequestFailure,
        args: [expect.any(Number), 'POST', '/api/commands', expect.any(Object), expect.any(Object)],
      }),
    ]);
  });

  test('init account sets state', () => {
    const account = Map({ id: 'uid1' });
    const action = actions.initAccount({ account });
    const after = accountReducer(Map(), action);
    expect(after.get('account')).toEqual(account);
  });
});
```

---

## Frontend: Typed Selectors

Selectors use reselect for memoization, working with Immutable.js:

```typescript
import { createSelector } from 'reselect';
import { List } from 'immutable';

// Base selectors
export const selectAccount = (state: RootState) => state.account.get('account');
export const selectAccountId = (state: RootState) => selectAccount(state)?.get('id');

// Derived selectors with memoization
export const selectAccountProducts = createSelector(
  selectAccount,
  (account) => account?.get('products') || Map()
);

export const selectActiveProductNames = createSelector(
  selectAccountProducts,
  (products) => products.filter(Boolean).keySeq().toArray()
);

// Route-aware selectors
export const selectUserIdFromPath = createSelector(
  selectRouterPathname,
  (path): string | null => {
    const match = matchPath(path, { path: '/admin/users/:userId' });
    return match ? (match.params as any).userId : null;
  }
);

// Composite selectors combining multiple inputs
export const selectUserWithProducts = createSelector(
  selectUsers,
  selectUserIdFromPath,
  (users, userId) => users.find((u) => u.get('id') === userId)
);
```

---

## Frontend: Component Patterns

### Typed Hooks

```typescript
import { TypedUseSelectorHook, useDispatch, useSelector } from 'react-redux';

export const useAppDispatch = () => useDispatch<AppDispatch>();
export const useAppSelector: TypedUseSelectorHook<RootState> = useSelector;
```

### Feature Components

```tsx
import React, { useCallback, useMemo } from 'react';
import { useAppDispatch, useAppSelector } from 'app/helpers/hooks';
import { selectAccount } from 'app/selectors/account';

interface PlanSelectorProps {
  productId: string;
}

const PlanSelector: React.FC<PlanSelectorProps> = ({ productId }) => {
  const dispatch = useAppDispatch();
  const account = useAppSelector(selectAccount);

  const applyCommand = useCallback(
    (cmdType: string, params?: Record<string, unknown>) =>
      dispatch.admin.apiRequestCommandWithHandledCatch({
        cmdType,
        userId: account?.get('id'),
        params,
        context: { cmdType },
      }),
    [account, dispatch.admin]
  );

  const currentPlan = useMemo(
    () => account?.getIn(['products', productId, 'plan']),
    [account, productId]
  );

  return (
    <div className="plan-selector">
      <h3>Current Plan: {currentPlan?.get('name')}</h3>
      <button onClick={() => applyCommand('change_plan', { new_plan_id: 'pro' })}>
        Upgrade to Pro
      </button>
    </div>
  );
};
```

### The Command Bridge

The same `applyCommand` pattern used throughout the frontend mirrors the backend exactly: components dispatch a `cmd_type` string with parameters, the API resolves it to a Ruby command class, validates, and applies.

```
Frontend: dispatch({ cmdType: 'change_plan', params: { new_plan_id: 'pro' } })
    |
    v
API: Commands.public_cmds['change_plan'].new(params)
    |
    v
Command: validates, returns events
    |
    v
Events: persisted, projections updated
    |
    v
Response: updated entity sent back to frontend
    |
    v
Reducer: state.set('account', fromJS(updatedEntity))
```

---

## Design Philosophy

### Why Event Sourcing?

- **Audit trail for free.** Every state change is recorded with who, when, and why.
- **Time travel.** Reconstruct state at any historical point.
- **Decoupled side effects.** Events declare jobs; the infrastructure handles execution.
- **Safe refactoring.** Change projections without losing data. Replay events to test new logic.

### Why Immutable Value Objects?

- **Thread safety.** No shared mutable state.
- **Predictable event application.** `event.apply_to_account(account)` always returns a new value.
- **Deep equality for free.** Compare by value, not reference.
- **Serialization round-trips.** `dry-struct` + JSON = reliable persistence.

### Why redux-loop over thunks/sagas?

- **Effects as data.** Side effects are return values, not imperative calls. Testable without mocking.
- **Reducer purity (almost).** The reducer describes what to do, not how. The middleware executes.
- **Natural fit with Immutable.js.** Both treat state as values.

### Why the Anti-Corruption Layer?

External systems speak different languages. Pharmacy APIs, payment providers, and EHR systems each have their own schemas, conventions, and failure modes. The Action layer:

- Stores raw webhook data before processing (nothing is lost)
- Translates foreign concepts to domain events
- Isolates retry logic and error handling
- Prevents external schema changes from rippling through the domain

### The Full-Stack Immutability Theme

This architecture commits to immutability at every layer:

| Layer | Tool | Pattern |
|-------|------|---------|
| Ruby value objects | `dry-struct` | Frozen structs, `merge` returns new instances |
| Nested updates | `UpdateHelpers` | Path-based functional transforms |
| Events | Event store | Append-only, never modified |
| Redux state | `Immutable.js` | `Map`, `List`, `fromJS` |
| Reducers | `redux-loop` | Pure functions returning `[state, effect]` |

The consistency across layers means the same mental model applies everywhere: **data flows forward, state is never mutated in place, and every transition is explicit and traceable.**

---

*Architecture by [Konstantin Paschenko](https://github.com/hronax)*
