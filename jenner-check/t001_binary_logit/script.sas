/* Mock rows shaped like Top6_hb_FINAL from Group5_Project_Binary Logit_Code.sas */
data Top6_hb_FINAL;
length Brand $1 Feature_coupon Feature_largead Feature_mediumad Feature_smallad 8;
do i = 1 to 96;
  Cable_TV = mod(i*7,5) > 1;
  Family_Size_1 = mod(i*3,7) < 3;
  Family_Size_2 = mod(i*5,7) in (3,4);
  Feature_largead = mod(i*11,13) = 0;
  Feature_mediumad = mod(i*11,13) = 1;
  Feature_coupon = mod(i*11,13) = 2;
  Feature_smallad = mod(i*11,13) = 3;
  HH_Income = mod(i*13,3);
  MAJOR_DISPLAY = mod(i*17,11) < 2;
  MINOR_DISPLAY = mod(i*17,11) in (2,3,4);
  MALE_SMOKE = mod(i*19,9) < 3;
  NOT_Employed = mod(i*23,8) < 2;
  No_Children = mod(i*29,5) < 3;
  Panel_YES = mod(i*31,6) < 4;
  PriceReduction = mod(i*37,10) < 3;
  VOL_EQ = 0.5 + mod(i*41,7)/4;
  DOLLARS = 3 + mod(i*43,17)/2 + 2*VOL_EQ;
  score = 0.5*Cable_TV - 0.6*MAJOR_DISPLAY + 0.4*PriceReduction - 0.1*DOLLARS + 0.4*Panel_YES - 0.3*MALE_SMOKE + (mod(i*53,10)-4.5)*0.9 + (mod(i*59,7)-3)*0.5;
  if score > 0 then Brand = '1'; else Brand = '0';
  output;
end;
drop i score;
run;

proc logistic data = Top6_hb_FINAL;
class   Cable_TV  Family_Size_1 Family_Size_2  Feature_largead Feature_mediumad  Feature_coupon Feature_smallad  HH_Income   MAJOR_DISPLAY  MALE_SMOKE MINOR_DISPLAY    NOT_Employed     No_Children  Panel_YES PriceReduction  ;
model Brand(event='1') = Cable_TV  Family_Size_1 Family_Size_2 Feature_largead Feature_mediumad  Feature_coupon Feature_smallad   HH_Income  MAJOR_DISPLAY  MALE_SMOKE MINOR_DISPLAY    NOT_Employed    No_Children  Panel_YES PriceReduction VOL_EQ  DOLLARS ;
OUTPUT OUT=top6_hb_out_SIG1 P=PRED_PROB;
run;

DATA BL_final;SET top6_hb_out_SIG1;
IF PRED_PROB>0.5 THEN P_final='yes';
IF PRED_PROB<=0.5 THEN P_final='no';
RUN;

proc freq data=BL_final;
tables brand*P_final;
run;
