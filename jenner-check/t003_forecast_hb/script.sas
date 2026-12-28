/* Mock weekly Hills Brothers dollar sales shaped like TS1 in TimeSeries Group5.sas */
data TS1;
do week = 1 to 80;
  dollars = 5000 + 12*week + 400*sin(week/4) + 150*mod(week*37,7);
  output;
end;
run;

proc forecast data=TS1 
	lead=52
	out=ram1;
var dollars;
run;
proc print data=ram1 ;
run;
proc means data = ram1; Var dollars; run;
