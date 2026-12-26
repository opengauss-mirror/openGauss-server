# Unicode data for the positional tokenizer

`punctuation_16_0_0.h` contains the `General_Category=P*` code points from
the Unicode 16.0.0 [DerivedGeneralCategory.txt](https://www.unicode.org/Public/16.0.0/ucd/extracted/DerivedGeneralCategory.txt).
The generator sorts the code points and combines adjacent ranges. The SHA-256
of the source file is `7676ab755a41ef82108460238569e60ad65c191ddafe61b36c6765ec1353f293`.

From `contrib/jieba_tokenizer`, regenerate the include with the downloaded
Unicode data file:

```sh
python3 tools/generate_unicode_punctuation.py DerivedGeneralCategory.txt unicode/punctuation_16_0_0.h
```

The Unicode [PropList.txt](https://www.unicode.org/Public/16.0.0/ucd/PropList.txt)
defines the `White_Space` property used in `position_tokenizer.cpp`.
Both properties are fixed for the current positional analyzer revision because
a change can alter phrase positions in stored indexes.

The Unicode data is subject to the [Unicode License v3](LICENSE)
(`Unicode-3.0`). The installation includes this notice as
`lib/jieba_dict/LICENSE.unicode`.
