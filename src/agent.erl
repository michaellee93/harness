-module(agent).

-behaviour(gen_server).

-export([start_link/1, init/1, handle_cast/2, handle_call/3, handle_info/2]).

start_link(Opts) ->
  gen_server:start_link({local, ?MODULE}, ?MODULE, Opts, []).

init(Opts) ->
  case os:getenv("OPENAI_API_KEY") of
    false ->
      {stop, missing_api_key};
    Key ->
      {ok,
       #{api_key => Key,
         model => <<"gpt-6-luna">>,
         instructions =>
           maps:get(instructions,
                    Opts,
                    <<"You are a personal agent. Assist your users with whatever they "
                      "ask you to do">>),
         pending => [],
         tool_calls => #{},
         tool_call_results => [],
         message_history => []}}
  end.

call_tool(AgentPid, Name, CallId, Args) when is_binary(Args) ->
  call_tool(AgentPid, Name, CallId, json:decode(Args));
call_tool(AgentPid, <<"get_weather">>, CallId, #{<<"city">> := City}) ->
  Result = weather:get_weather(City),
  AgentPid ! {tool_call, CallId, Result};
call_tool(AgentPid, <<"bash">>, CallId, #{<<"command">> := Command}) ->
  Result = computer:bash(Command),
  AgentPid ! {tool_call, CallId, Result}.

dispatch_tool(#{<<"name">> := Name,
                <<"call_id">> := CallId,
                <<"arguments">> := Args},
              #{tool_calls := ToolCalls, reply_to := ReplyTo} = State) ->
  ReplyTo ! {msg, tool, Name},
  AgentPid = self(),
  % todo supervise this
  spawn(fun() -> call_tool(AgentPid, Name, CallId, Args) end),
  State#{tool_calls => ToolCalls#{CallId => true}}.

call_openai(#{api_key := Key,
              model := Model,
              instructions := Instructions,
              tool_call_results := ToolResults,
              pending := Pending,
              message_history := Messages} =
              State) ->
  FullMessages = lists:append([Pending, ToolResults, Messages]),
  {ok, RequestPid} =
    openai:responses(#{model => Model,
                       instructions => Instructions,
                       input =>
                         lists:append([msg_to_content(Msg) || Msg <- lists:reverse(FullMessages)]),
                       tools => [weather:tool()] ++ computer:tool()},
                     #{api_key => Key, stream => true}),
  {noreply,
   State#{request_pid => RequestPid,
          api_call => in_progress,
          response_complete => false,
          pending => [],
          tool_call_results => [],
          tool_calls => #{},
          message_history => FullMessages}}.

handle_cast({user, message, _From, Msg}, #{api_call := in_progress} = State) ->
  Pending = maps:get(pending, State, []),
  {noreply, State#{pending => [{user, Msg} | Pending]}};
handle_cast({user, message, From, Msg}, #{pending := Pending} = State) ->
  call_openai(State#{reply_to => From, pending => [{user, Msg} | Pending]});
handle_cast(_Msg, State) ->
  {noreply, State}.

response_completed(#{pending := Pending,
                     tool_calls := ToolsInProgress,
                     reply_to := ReplyTo,
                     tool_call_results := ToolResults} =
                     State0) ->
  State = State0#{response_complete => true},
  case {map_size(ToolsInProgress), length(ToolResults), length(Pending)} of
    {0, 0, 0} ->
      ReplyTo ! {msg, done},
      State1 = maps:remove(reply_to, State),
      State2 = maps:remove(request_pid, State1),
      {noreply, State2#{api_call => idle}};
    {0, _, _} ->
      call_openai(State);
    _ ->
      {noreply, State}
  end.

handle_info({openai, Pid, event, {response, completed}, #{<<"response">> := Response}},
            #{request_pid := Pid, message_history := MsgHistory} = State) ->
  response_completed(State#{message_history => [{assistant, Response} | MsgHistory]});
handle_info({openai, Pid, started, _},
            #{reply_to := _ReplyTo, request_pid := Pid} = State) ->
  {noreply, State};
handle_info({openai, Pid, event, {response, output_text, delta}, #{<<"delta">> := Text}},
            #{reply_to := ReplyTo, request_pid := Pid} = State) ->
  ReplyTo ! {msg, delta, Text},
  {noreply, State};
handle_info({openai,
             Pid,
             event,
             {response, output_item, done},
             #{<<"item">> := #{<<"type">> := <<"function_call">>} = Item}},
            #{request_pid := Pid} = State) ->
  {noreply, dispatch_tool(Item, State)};
handle_info({openai, _Pid, event, {response, failure}, Data}, State) ->
  io:format("TODO: handle error [~p]~n", [Data]),
  {noreply, State#{}};
handle_info({openai, _Pid, event, {response, incomplete}, Data}, State) ->
  io:format("TODO: handle error [~p]~n", [Data]),
  {noreply, State};
handle_info({tool_call, CallId, Result},
            #{tool_call_results := ToolResults, tool_calls := ToolCalls} = State) ->
  NewToolCalls = maps:remove(CallId, ToolCalls),
  case {map_size(NewToolCalls), maps:get(response_complete, State, false)} of
    {0, true} ->
      call_openai(State#{tool_calls => NewToolCalls,
                         tool_call_results => [{tool_call_result, CallId, Result} | ToolResults]});
    _ ->
      {noreply,
       State#{tool_calls => NewToolCalls,
              tool_call_results => [{tool_call_result, CallId, Result} | ToolResults]}}
  end;
handle_info(_Whatever, State) ->
  %io:format("INFO: ~p~n", [_Whatever]),
  {noreply, State}.

handle_call(_Msg, _From, State) ->
  {reply, ok, State}.

msg_to_content({tool_call_result, CallId, Result}) ->
  [#{type => <<"function_call_output">>,
     call_id => CallId,
     output => iolist_to_binary(Result)}];
msg_to_content({user, Msg}) ->
  [#{role => <<"user">>, content => [#{type => <<"input_text">>, text => Msg}]}];
msg_to_content({assistant, #{<<"output">> := OutputItems}}) ->
  OutputItems.
