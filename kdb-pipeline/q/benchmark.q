/ q benchmark used by benchmarks/benchmark_speed.py.
/ Input CSV columns without header: seq,sym,side,price,size

csvPath:`$ .z.x 0
rows:("JSSFI"; ",") 0: csvPath
t:flip `seq`sym`side`price`size!rows
calc:{select vwap:size wavg price, ticks:count i by sym from t where side=`trade}
result:calc[]
show result
\\
