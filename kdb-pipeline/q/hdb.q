/ HDB: saves RDB tables as partitioned on-disk kdb+ data.
/ Start: q q/hdb.q

\l q/schema.q

hdbRoot:`$":data/hdb-q"

writedown:{[date;trade;quote]
  root:hdbRoot,date;
  root set `trade`quote!(trade;quote);
  .Q.chk hdbRoot;
  `wrote
 }

loadDate:{[date]
  root:hdbRoot,date;
  if[not root~key root; '"date partition not found"];
  value root
 }

