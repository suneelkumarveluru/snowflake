from pathlib import Path
from snowflake.snowpark import Session
from snowflake.snowpark.types import StringType
s=Session.builder.config("connection_name","default").create()
try:
    s.sproc.register_from_file(str(Path(__file__).with_name("sedex.py")),func_name="main",name="SEDEX.CORE.EXECUTE_EXTRACT",return_type=StringType(),input_types=[StringType()]*6,is_permanent=True,stage_location="@SEDEX.CORE.OUTBOUND",packages=["snowflake-snowpark-python"],replace=True,execute_as="caller")
finally:
    s.close()
