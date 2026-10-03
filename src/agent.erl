-module(agent).

-behaviour(gen_server).

-export([start_link/1, init/1, handle_cast/2, handle_call/3, handle_info/2]).

-define(WEATHER_TOOL,
        #{type => <<"function">>,
          name => <<"get_weather">>,
          description => <<"Get the current weather">>,
          parameters =>
            #{type => <<"object">>,
              properties => #{city => #{type => <<"string">>}},
              required => [<<"city">>],
              additionalProperties => false},
          strict => true}).

start_link(Opts) ->
  gen_server:start_link({local, ?MODULE}, ?MODULE, Opts, []).

init([]) ->
  case os:getenv("OPENAI_API_KEY") of
    false ->
      {stop, missing_api_key};
    Key ->
      {ok,
       #{api_key => Key,
         pending => [],
         message_history => []}}
  end.

handle_cast({user, message, _From, Msg}, #{api_call := in_progress} = State) ->
  Pending = maps:get(pending, State, []),
  {noreply, State#{pending => [{user, Msg} | Pending]}};
handle_cast({user, message, From, Msg},
            #{message_history := MsgHistory, api_key := Key} = State) ->
  NewHistory = [{user, Msg} | MsgHistory],
  {ok, RequestPid} =
    openai:responses(#{model => <<"gpt-4o-mini">>,
                       input => [msg_to_content(H) || H <- lists:reverse(NewHistory)],
                       tools => [?WEATHER_TOOL]},
                     #{api_key => Key, stream => true}),
  {noreply,
   State#{api_call => in_progress,
          request_pid => RequestPid,
          reply_to => From,
          message_history => NewHistory}};
handle_cast(_Msg, State) ->
  {noreply, State}.

% openai
handle_info({openai, Pid, started, _},
            #{reply_to := _ReplyTo, request_pid := Pid} = State) ->
  {noreply, State};
handle_info({openai, Pid, event, {response, completed}, _Data},
            #{reply_to := ReplyTo,
              pending := [],
              request_pid := Pid} =
              State) ->
  ReplyTo ! {msg, done},
  State1 = maps:remove(reply_to, State),
  State2 = maps:remove(request_pid, State1),
  {noreply, State2#{api_call => idle}};
handle_info({openai, Pid, event, {response, completed}, _Data},
            #{pending := Pending, request_pid := Pid} = State) ->
  Key = maps:get(api_key, State),
  {ok, RequestPid} =
    openai:responses(#{model => <<"gpt-6-luna">>,
                       input =>
                         [msg_to_content(PendingMsg) || PendingMsg <- lists:reverse(Pending)]},
                     #{api_key => Key, stream => true}),
  {noreply, State#{request_pid => RequestPid, pending => []}};
handle_info({openai, Pid, event, {response, output_text, delta}, #{<<"delta">> := Text}},
            #{reply_to := ReplyTo, request_pid := Pid} = State) ->
  ReplyTo ! {msg, delta, Text},
  {noreply, State};
%handle_info({openai, _Pid, event, {response, X}, _Data}, State) ->
%  io:format("INFO: ~p~n", [X]),
%  {noreply, State};
%handle_info({openai, _Pid, event, {response, X, Y}, _Data}, State) ->
%  io:format("INFO: ~p ~p~n", [X, Y]),
%  {noreply, State};
% tools
handle_info({tool_call, _Result}, State) ->
  {noreply, State};
handle_info(_Whatever, State) ->
  %  io:format("INFO: ~p~n", [Whatever]),
  {noreply, State}.

handle_call(_Msg, _From, State) ->
  Key = maps:get(api_key, State),
  {ok, RequestPid} =
    openai:responses(#{model => <<"gpt-6-luna">>,
                       %                       input => <<"What is the weather in melb brother">>,
                       input =>
                         <<"You are a LinkedIn thought leader, explain the agentic ai revolution "
                           "to me in two sentences. Don't skimp on the buzzwords and don't "
                           "worry about cogency">>},
                     %%                       tools => [?WEATHER_TOOL]},
                     #{api_key => Key, stream => true}),

  {ok, done} = recv(RequestPid),
  {reply, ok, State}.

recv(Pid) ->
  receive
    {openai, Pid, started, _} ->
      recv(Pid);
    {openai, Pid, event, {response, output_text, delta}, #{<<"delta">> := Text}} ->
      io:put_chars(Text),
      recv(Pid);
    {openai, Pid, error, Reason} ->
      {error, Reason};
    {openai, Pid, event, {response, completed}, _Data} ->
      io:format("~n"),
      {ok, done};
    {openai, Pid, event, _Event, _Data} ->
      recv(Pid);
    Message ->
      io:format("~nUNHANDLED: ~p~n", [Message]),
      recv(Pid)
  end.

msg_to_content({user, Msg}) ->
  #{role => <<"user">>, content => [#{type => <<"input_text">>, text => Msg}]}.
