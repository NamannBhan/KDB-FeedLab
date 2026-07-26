/ Shared schemas for the q version of the market-data plant.

\d .demo

tradeSchema:flip `time`sym`price`size`srcSeq!(`timestamp$();`symbol$();`float$();`int$();`long$())
quoteSchema:flip `time`sym`bid`ask`bidSize`askSize`srcSeq!(`timestamp$();`symbol$();`float$();`float$();`int$();`int$();`long$())

upsertTrade:{[row] `trade upsert row}
upsertQuote:{[row] `quote upsert row}

\d .

