/* Mock rows shaped like Desc1/Desc2 (coffee_groc_1114_1165) in TimeSeries Group5.sas */
data Desc1;
do IRI_KEY = 1 to 5;
  do WEEK = 1 to 10;
    VEND = 100 + mod(IRI_KEY*WEEK,4);
    UNITS = 1 + mod(IRI_KEY*3 + WEEK,6);
    DOLLARS = UNITS * (2.5 + mod(WEEK,3)/2);
    output;
  end;
end;
run;

proc sql;
CREATE TABLE vend AS
    SELECT vend,sum(dollars) as dollars
    FROM Desc1
	group by vend
	order by dollars desc;
QUIT;
proc print data = vend (obs=10); run;

proc sql;
CREATE TABLE vend1 AS
    SELECT week,sum(dollars) as dollars
    FROM Desc1
	group by week
	order by dollars desc;
QUIT;
proc print data=vend1 ;run; 
