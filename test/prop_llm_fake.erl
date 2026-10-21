-module(prop_llm_fake).
-include_lib("proper/include/proper.hrl").

prop_chunks_roundtrip() ->
    ?FORALL(
        {Text, Size},
        {binary(), pos_integer()},
        iolist_to_binary(llm_fake:chunks(Text, Size)) =:= Text
    ).

valid_utf8(Bin) -> unicode:characters_to_binary(Bin) =:= Bin.

prop_chunks_valid_utf8() ->
    ?FORALL(
        {Text, Size},
        {utf8(), pos_integer()},
        lists:all(
            fun valid_utf8/1,
            llm_fake:chunks(Text, Size)
        )
    ).
