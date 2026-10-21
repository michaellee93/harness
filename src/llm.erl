-module(llm).

%% The provider-neutral interface the agent talks to. Each provider module
%% translates our entries and tools into its wire format, and its stream back
%% into event() messages sent to the caller as {llm, Ref, event()}.

-export([start/2, cancel/2, config/1, default_provider/0, default_model/1]).

-export_type([
    provider/0, part/0, entry/0, tool/0, request/0, event/0, message/0, config/0
]).

-type provider() :: atom().

-type part() ::
    {text, binary()}
    | {tool_call, CallId :: binary(), Name :: binary(), Args :: binary()}
    %% Something only the provider that produced it can read back, e.g. reasoning items. Other providers should drop it.
    | {opaque, provider(), term()}.

-type entry() ::
    {user, binary()}
    | {assistant, [part()]}
    | {tool_result, CallId :: binary(), Output :: binary()}.

%% parameters is a JSON schema.
-type tool() :: #{name := binary(), description := binary(), parameters := map()}.

-type request() :: #{
    model := binary(),
    instructions := binary(),
    %% Oldest first.
    input := [entry()],
    tools := [tool()]
}.

-type event() ::
    {text_delta, binary()}
    | {tool_call_started, CallId :: binary(), Name :: binary()}
    | {tool_call, CallId :: binary(), Name :: binary(), Args :: binary()}
    | {done, [part()]}
    | {error, term()}.

-type message() :: {llm, Ref :: pid(), event()}.

-type config() :: #{module := module(), atom() => term()}.

%% Starts a streamed request. Events go to the caller until {done, _} or
%% {error, _}; the request stops if the caller dies.
-callback start(request(), config()) -> {ok, Ref :: pid()} | {error, term()}.
-callback cancel(Ref :: pid()) -> ok.

-spec start(provider(), request()) -> {ok, pid()} | {error, term()}.
start(Provider, Request) ->
    case config(Provider) of
        {ok, #{module := Module} = Config} -> Module:start(Request, Config);
        Error -> Error
    end.

-spec cancel(provider(), pid()) -> ok.
cancel(Provider, Ref) ->
    case config(Provider) of
        {ok, #{module := Module}} -> Module:cancel(Ref);
        _ -> ok
    end.

%% Providers live in the harness app env, so a node can add one at runtime
%% with application:set_env(harness, providers, ...).
-spec config(provider()) -> {ok, config()} | {error, {unknown_provider, provider()}}.
config(Provider) ->
    Providers = application:get_env(harness, providers, #{}),
    case Providers of
        #{Provider := #{module := _} = Config} -> {ok, Config};
        _ -> {error, {unknown_provider, Provider}}
    end.

-spec default_provider() -> provider().
default_provider() ->
    application:get_env(harness, default_provider, openai).

-spec default_model(provider()) -> binary().
default_model(Provider) ->
    case config(Provider) of
        {ok, #{model := Model}} -> Model;
        _ -> <<"default">>
    end.
