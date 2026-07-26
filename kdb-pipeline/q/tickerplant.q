/ Tickerplant: accepts normalized events, appends to a durable log, and fans out to subscribers.
/ Start: q q/tickerplant.q -p 5010

\l q/schema.q

\d .tp

subs:()
logFile:`$":logs/tickerplant.qlog"
seq:0

sub:{[handle]
  subs,:handle;
  `subscribed
 }

pub:{[table;row]
  seq+:1;
  value logFile 0: enlist string (`seq`table`row)!(seq;table;row);
  {neg[x](`upd;table;row)} each subs;
  seq
 }

\d .

