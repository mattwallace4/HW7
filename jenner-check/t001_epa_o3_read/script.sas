data hw7.EPADataO3(drop=_:);
  infile datalines dlm=',' firstobs=2;
  input _date $ siteid poc aqs aqi count aqscode;
  _date1=compress(_date,,'p');
  date=input(_date1,mmddyy6.);
datalines;
Date,Site,POC,AQS,AQI,Count,Code
01/01/20,370010002,1,0.031,29,17,44201
01/02/20,370010002,1,0.036,33,17,44201
01/03/20,370010002,1,0.044,41,17,44201
01/01/20,370570002,1,0.029,27,17,44201
01/02/20,370570002,1,0.052,48,17,44201
01/03/20,370570002,1,0.061,87,17,44201
;
run;

proc print data=hw7.EPADataO3;
  format date yymmdd10.;
run;
