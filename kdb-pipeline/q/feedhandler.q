/ Feedhandler: parses FIX-style tag=value messages and publishes normalized ticks to the tickerplant.
/ Start after tickerplant: q q/feedhandler.q :5010

tp:()
if[count .z.x; tp:hopen `$ .z.x 0]

sideMap:("0";"1";"2")!`bid`ask`trade

parseFix:{[raw]
  parts:"|" vs raw;
  parts:parts where 0<count each parts;
  (!/) flip "=" vs/: parts
 }

normalize:{[raw]
  msg:parseFix raw;
  side:sideMap msg "269";
  sym:`$msg "55";
  px:"F"$msg "270";
  sz:"I"$msg "271";
  srcSeq:"J"$msg "34";
  $[side=`trade;
    (`trade; enlist `time`sym`price`size`srcSeq!(.z.p;sym;px;sz;srcSeq));
    (`quote; enlist `time`sym`bid`ask`bidSize`askSize`srcSeq!(.z.p;sym;$[side=`bid;px;0n];$[side=`ask;px;0n];$[side=`bid;sz;0N];$[side=`ask;sz;0N];srcSeq))]
 }

onFix:{[raw]
  event:normalize raw;
  if[0=type tp; '"tickerplant handle not open"];
  tp (`.tp.pub;event 0;event 1)
 }
