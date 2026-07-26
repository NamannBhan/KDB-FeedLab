/ Gateway: exposes query functions over IPC for dashboards, notebooks, or Python services.
/ Start: q q/gateway.q :5011 -p 5012

rdb:()
if[count .z.x; rdb:hopen `$ .z.x 0]

latest:{[syms] rdb(`getLatest;syms)}
recentTrades:{[n] rdb(`getTrades;n)}
