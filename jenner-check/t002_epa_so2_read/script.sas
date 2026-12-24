data hw7.EPADataSO2(drop=_:);
  infile datalines dlm=',' firstobs=2 truncover;
  input    siteid aqscode poc
        #2 _date $
		#3 _aqs $
		#4 _aqi $
		#5 _count $
		
  ;
  _date1=input(compress(_date,,'lu'),12.);
  date=_date1+21549; *adjusting the dates to be ready for conversion to sas dates. I properly format them when joining in a later step;
  aqs=input(compress(_aqs,,'lu'),12.);
  aqi=input(compress(_aqi,,'lu'),12.);
  count=input(compress(_count,,'lu'),12.);
datalines;
header
370010002,42401,1
Day1
3.1ppb
4
23
370570002,42401,1
Day2
5.0ppb
7
24
;
run;

proc print data=hw7.EPADataSO2;
  format date yymmdd10.;
run;
