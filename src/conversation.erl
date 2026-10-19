-module(conversation).

-export([new/2, append/3, load/1, create_tables/0, wait_for_tables/0, claim/1, new_id/0, create/3]).

-record(entry, {key, item}).
-record(conversation, {id, next_seq, model_kind, instructions, base_commit, patch, owner}).

wait_for_tables() -> 
  mnesia:wait_for_tables([entry, conversation], 30000).


created_or_exists(TableResult) -> 
  case TableResult of 
     {atomic, ok} -> ok;
     {aborted, {already_exists, _}} -> ok;
     O -> {error, O}
    end.

create_tables() -> 
  ok = created_or_exists(mnesia:create_table(entry, [
                                   {attributes, record_info(fields, entry)}, 
                                   {type, ordered_set},
                                   {disc_copies, [node()]},
                                   {majority, true}
                                  ])),

  ok = created_or_exists(mnesia:create_table(conversation, [
                                   {attributes, record_info(fields, conversation)}, 
                                   {type, ordered_set},
                                   {disc_copies, [node()]},
                                   {majority, true}
                                  ])),
  ok.



new_id() -> binary:encode_hex(crypto:strong_rand_bytes(8), lowercase).

create(Id, #{model := Model, instructions := Instructions}, Entries) -> 
  case mnesia:transaction(fun() -> 
                         case mnesia:read(conversation, Id, write) of 
                           [] -> 
                                      Next = lists:foldl(fun(Item, S)->
                                                            mnesia:write(#entry{
                                                                           key = {Id, S},
                                                                           item = Item 
                                                                          }),
                                                            S + 1
                                                         end, 1, Entries),

                                      mnesia:write(#conversation{
                                         id = Id,
                                         model_kind = Model,
                                         next_seq = Next,
                                         base_commit = none,
                                         instructions = Instructions,
                                         patch = none,
                                         owner = {node(), 1} 
                                      }),


                                      {Next, 1};

                           [_] -> mnesia:abort(id_taken)
                         end

                          end) of 
    {atomic, V} -> {ok, V};
    {aborted, Reason} -> {error, Reason}
  end.


new(Id, #{model:= Model, instructions:=Instructions}) ->
  case mnesia:transaction(fun()->
                         case mnesia:read(conversation, Id, write) of 
                           [] -> mnesia:write(#conversation{
                                         id = Id,
                                         model_kind = Model,
                                         next_seq = 1,
                                         base_commit = none,
                                         instructions = Instructions,
                                         patch = none,
                                         owner = {node(), 1} 
                                      });
                           [_] -> mnesia:abort(id_taken)
                         end
                     end) of 
    {atomic, _} -> Id;
    {aborted, Reason} -> {error, Reason}
  end.


% Messages should be sorted oldest to newest left to right
append(Id, Epoch, Messages) -> case mnesia:transaction(fun()->
                                                     H = case mnesia:read(conversation, Id, write) of 
                                                       [C] -> C;
                                                        _ -> mnesia:abort(not_found)
                                                     end,
                                                     case H#conversation.owner of
                                                     {_, Epoch} ->  ok;
                                                       _ -> mnesia:abort(fenced)
                                                     end,

                                                     Seq = H#conversation.next_seq,

                                                     Next = lists:foldl(fun(Item, S)->
                                                                           mnesia:write(#entry{
                                                                                          key = {Id, S},
                                                                                          item = Item 
                                                                                         }),
                                                                           S + 1
                                                                        end, Seq, Messages),



                                                     mnesia:write(H#conversation{
                                                                    next_seq = Next 
                                                                   }),
                                                     Next
                               end) of 
                                  {atomic, Next} -> {ok, Next};
                                  {aborted, Reason} -> {error, Reason}
                               end.

load(Id) -> case mnesia:transaction(fun()->
                                   H = case mnesia:read(conversation, Id, write) of 
                                     [C] -> C;
                                      _ -> mnesia:abort(not_found)
                                   end,
                                   Msgs = mnesia:match_object(entry, #entry{key={Id,'_'}, item = '_'}, read),
                                   {H, Msgs}
                               end) of 
              {atomic, {C, Entries}} -> {ok, to_map(C), [I || #entry{item = I} <- Entries]};
              {aborted, Reason} -> {error, Reason}
            end.


claim(Id) -> 
  case mnesia:transaction(fun() -> 
                              case mnesia:read(conversation, Id, write) of 
                                [#conversation{owner = {_, Epoch}} = C] -> 
                                  New = Epoch + 1,
                                  mnesia:write(C#conversation{ owner = {node(), New} }),
                                  New;
                                [] -> mnesia:abort(not_found)
                              end
                          end) of 
    {atomic, Epoch} -> {ok, Epoch};
    {aborted, Reason} -> {error, Reason}
  end.

-spec to_map(tuple()) -> map().
to_map(#conversation{id = Id, model_kind = Model, instructions = Instructions}) -> 
  #{id => Id, model => Model, instructions => Instructions}.

