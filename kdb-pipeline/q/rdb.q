/ RDB: keeps today's hot in-memory data and subscribes to the tickerplant.
/ Start: q q/rdb.q :5010 -p 5011

\l q/schema.q

trade:.demo.tradeSchema
quote:.demo.quoteSchema

upd:{[table;row]
  if[table=`trade;`trade upsert row];
  if[table=`quote;
    quote upsert update bid:fills bid, ask:fills ask, bidSize:fills bidSize, askSize:fills askSize by sym from row]
 }

tp:()
if[count .z.x;
  tp:hopen `$ .z.x 0;
  tp(`.tp.sub;.z.w)]

getLatest:{[symFilter]
  $[0=count symFilter;quote;select from quote where sym in symFilter]
 }

getTrades:{[n] n#trade}
