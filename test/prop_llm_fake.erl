-module(prop_llm_fake).
-include_lib("proper/include/proper.hrl").

prop_chunks_roundtrip() ->
    ?FORALL(
        {Text, Size},
        {binary(), pos_integer()},
        iolist_to_binary(llm_fake:chunks(Text, Size)) =:= Text
    ).
