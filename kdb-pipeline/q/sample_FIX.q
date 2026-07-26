/ Tiny FIX generator for manual feedhandler testing.

fix:{[seq;sym;side;px;sz]
  raze string each ("8=FIX.4.4|35=X|34=";seq;"|52=";.z.p;"|55=";sym;"|268=1|279=0|269=";side;"|270=";px;"|271=";sz;"|10=000|")
 }

