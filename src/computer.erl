-module(computer).

-export([tool/0, bash/1]).

tool() ->
  [#{type => <<"function">>,
     name => <<"bash">>,
     description => <<"Run a bash command on the computer">>,
     parameters =>
       #{type => <<"object">>,
         properties => #{command => #{type => <<"string">>}},
         required => [<<"command">>],
         additionalProperties => false},
     strict => true}].

bash(Command) when is_binary(Command) ->
  Port = open_port({spawn_executable, "/bin/bash"},
                   [binary, exit_status, use_stdio, stderr_to_stdout,
                    {args, ["-c", unicode:characters_to_list(Command)]}]),
  collect_output(Port, []).

collect_output(Port, Chunks) ->
  receive
    {Port, {data, Data}} ->
      collect_output(Port, [Data | Chunks]);
    {Port, {exit_status, Status}} ->
      Output = iolist_to_binary(lists:reverse(Chunks)),
      iolist_to_binary(io_lib:format("Exit status: ~B~n~s", [Status, Output]))
  end.
