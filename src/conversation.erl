-module(conversation).

-export([new/1, append/3, load/1, create_tables/0, wait_for_tables/0]).

-record(entry, {key, item}).
-record(conversation, {id, next_seq, model_kind, base_commit, patch, owner}).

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





new(#{model:= Model}=Opts) ->
  Id = binary:encode_hex(crypto:strong_rand_bytes(8), lowercase),
  case mnesia:transaction(fun()->
                         case mnesia:read(conversation, Id, write) of 
                           [] -> mnesia:write(#conversation{
                                         id = Id,
                                         model_kind = Model,
                                         next_seq = 1,
                                         base_commit = none,
                                         patch = none,
                                         owner = {node(), 1} 
                                      });
                           [_] -> mnesia:abort(id_taken)
                         end
                     end) of 
    {atomic, _} -> Id;
    {aborted, id_taken} -> new(Opts);
    {aborted, Reason} -> {error, Reason}
  end.


% Messages should be sorted oldest to newest left to right
append(Id, Epoch, Messages) -> mnesia:transaction(fun()->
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
                                                     Seq

                               end).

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

-spec to_map(record()) -> map().
to_map(#conversation{id = Id, model_kind = Model}) -> 
  #{id => Id, model => Model}.

