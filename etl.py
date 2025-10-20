#!/usr/bin/env python3

import os
from typing import List, Dict, Tuple, Optional, Any, Iterable

import re
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
from pyspark.sql import types as T
from functools import reduce 
import re
from pyspark.sql import functions as F, types as T

class Pipeline(object):
    def __init__(self, components:tuple):
        self.df = None
        self.components = components
        self.simulation = []

    def run(self):
        df = getattr(self, "df", None)
        print(df)
        for n, i in enumerate(self.components):
            if not df:
                df = i.run()
            else:
                df = i.run(df)
            self.simulation.append(df)
        return df

    def simulate(self):
        pass


class PipelineComponent(object):
    def __init__(self, *args, **kwargs):
        self.args = args
        self.kwargs = kwargs
        self.simulation = []

    def camel_to_snake(self, name: str) -> str:
        """Convert camelCase or PascalCase to snake_case."""
        s1 = re.sub("(.)([A-Z][a-z]+)", r"\1_\2", name)
        return re.sub("([a-z0-9])([A-Z])", r"\1_\2", s1).lower()

    def ensure_column(self, df, colname, default_value=None):
        if colname not in df.columns:
            return df.withColumn(colname, F.lit(default_value))

    # not sure how to do this yet... 
    # maybe we change the name to "assert" so after doing a thing, we can check to see if something is valid
    def warning(self, df, message):
        df.withColumn('event_warnings', F.array_union(F.col('event_warnings'), F.array(F.lit(self.message))))

    def run(self, df):
        '''
        A method to run the pipeline component. Anything done in here should be 
        photon/catalyst safe, should accept a spark dataframe as an input and return
        a dataframe
        '''
        return df

    def simulate(self, df):
        '''
        A method to test the pipeline component.
        This is incomplete.
        '''
        return df

class JSONLoad(PipelineComponent):
    def __init__(self, spark: SparkSession, path: str, columns= None, limit=None, filter=None):
        self.spark = spark
        self.path=path
        self.limit = limit
        self.filter = filter
        self.column_names = columns

    def run(self):
        df = self.spark.read.json(self.path)
        if self.filter:
            df=df.filter(self.filter)
        if self.column_names:
            #fixme: this doesn't work
            df=df.select(*self.column_names)
        if self.limit:
            df=df.limit(self.limit)
        return df

class Drop(PipelineComponent):
    def __init__(self, to_drop):
        self.to_drop = to_drop
        print(f'dropping: {self.to_drop}')
    def run(self, df):
        if isinstance(self.to_drop, str):
            return df.drop(self.to_drop)
        elif isinstance(self.to_drop, list):
            return df.drop(*self.to_drop)
        else:
            raise ValueError('column to drop must be a string or List[str]')

class Rename(PipelineComponent):
    """
    Rename a single column. See RenameMultiple to rename many at once.
    """
    def __init__(self, oldname, newname):
        self.oldname = oldname
        self.newname = newname
    def run(self, df):
        return df.withColumnRenamed(self.oldname, self.newname)

class RenameMultiple(PipelineComponent):
    """
    Rename multiple columns at once. 
    """
    def __init__(self, rename_map):
        self.rename_map = rename_map
    def run(self, df):
        newmap = [self.rename_map.get(c,c) for c in df.columns]
        return df.toDF(*newmap)

class GeoIP(PipelineComponent):
    """
    Accepts a geoip dataframe (specifically a maxmind extract) and
    joins based on ip_col_name. The new fields will be mapped onto 
    ip_col_name_geo_*

    This requires the geoip dataframe has two fields:
    start_ip_num and end_ip_num which are integers representing
    the first and last ip addresses of a subnet. 
    """
    # Lookup geoip info for a column
    # This will map ecs fields onto
    # the "parent" prefix of the ip. For example: 
    # if you pass it source_ip, it will map city 
    # to source_geo_city_name

    def __init__(self, geoip_df, ip_col_name):
        self.geoip_df = geoip_df
        self.ip_col_name = ip_col_name

    def run(self, df):
        # find "parent"
        parent = '_'.join(self.ip_col_name.split('_')[0:-1])
        # get int for ip
        df = df.withColumn(f'{self.ip_col_name}_int', (
            F.shiftleft(F.split(F.col(self.ip_col_name), r"\.")[0],24).cast("long") +
            F.shiftleft(F.split(F.col(self.ip_col_name), r"\.")[1],16).cast("long") +
            F.shiftleft(F.split(F.col(self.ip_col_name), r"\.")[2],8).cast("long") +
            F.split(F.col(self.ip_col_name), r"\.")[3].cast("long")
            ).cast("long")
        )
        df = df.join(self.geoip_df, (df[f'{self.ip_col_name}_int'] >= self.geoip_df.start_ip_num) & (df[f'{self.ip_col_name}_int'] <= self.geoip_df.end_ip_num), 'left')
        # add geoip provider
        df = df.withColumn(f'{parent}_geo_provider', F.lit('maxmind'))
        # map all the geoip fields onto parent
        df = df.withColumnRenamed('country_iso_code', f'{parent}_geo_country_iso_code')
        df = df.withColumnRenamed('country_name', f'{parent}_geo_country_name')
        df = df.withColumnRenamed('latitude', f'{parent}_geo_location_lat')
        df = df.withColumnRenamed('longitude', f'{parent}_geo_location_long')
        df = df.withColumnRenamed('city_name', f'{parent}_geo_city_name')
        df = df.withColumnRenamed('continent_code', f'{parent}_geo_continent_code')
        df = df.withColumnRenamed('continent_name', f'{parent}_geo_continent_name')
        df = df.withColumnRenamed('country_name', f'{parent}_geo_country_name')
        df = df.withColumnRenamed('postal_code', f'{parent}_geo_postal_code')
        df = df.withColumnRenamed('accuracy_radious', f'{parent}_geo_accuracy')
        df = df.withColumnRenamed('timezone', f'{parent}_geo_timezone')
        # drop the rest of the geoip columns
        df = df.drop(*self.geoip_df.columns)
        print(self.geoip_df.columns)
        return df

class SetDestinationAddr(PipelineComponent):
    """
    Take a column name for an ip address or hostname as input, do the following:
       * Check if it's an ip or hostname
       * Rename it to destination_ip or destination_domain depending
       * Set it to destination_address if not already set
       * Append it to related.ip/relates.hosts depending 
       * Optionally remove the original column
    """

    def __init__(self, srccolname, remove_src=True):
        self.colname = srccolname
        self.remove_src = remove_src
        self.ipv4_pattern = r'^(?:(?:25[0-5]|2[0-4]\d|1\d{3}|[1-9]?\d)\.){3}(?:25[0-5]|2[0-4]\d|1\d{2}|[1-9]?\d)$'
    def run(self, df):
        source_ip_col=self.colname
        newdf = (
            df  # if it's an ip:
                .withColumn("destination_ip", F.when(F.col(source_ip_col).rlike(self.ipv4_pattern), F.col(source_ip_col)))
                .withColumn("related_ip", F.when(F.col(source_ip_col).rlike(self.ipv4_pattern), F.array_union(F.col('related_ip'), F.array(F.col(source_ip_col)))))
                # if it's an ip:
                .withColumn("destination_domain", F.when(~F.col(source_ip_col).rlike(self.ipv4_pattern), F.col(source_ip_col)))
                .withColumn("related_hosts", F.when(~F.col(source_ip_col).rlike(self.ipv4_pattern), F.array_union(F.col('related_hosts'), F.array(F.col(source_ip_col)))))
        )
        newdf = self.ensure_column(newdf, 'destination_address', default_value=F.col(source_ip_col))
        if self.remove_src:
            newdf = newdf.drop(source_ip_col)
        return newdf

class SaveDelta(PipelineComponent):
    """
    Save as a deltatable, overwriting. This is really only used for testing
    """
    def __init__(self, path, mode='overwrite'):
        self.path=path
        if mode == 'overwrite':
            self.overwrite_schema="true"
    def run(self, df):
        df.write.format('delta').mode('overwrite').option("overwriteSchema", self.overwrite_schema).save(self.path)
        return df

class SetSourceAddr(PipelineComponent):
    """
    Take a column name for an ip address or hostname as input, do the following:
       * Check if it's an ip or hostname
       * Rename it to source_ip or source_domain depending
       * Set it to source_address if not already set
       * Append it to related.ip/relates.hosts depending 
       * Optionally remove the original column
    """
    def __init__(self, srccolname, remove_src=True):
        self.colname = srccolname
        self.remove_src = remove_src
        self.ipv4_pattern = r'^(?:(?:25[0-5]|2[0-4]\d|1\d{2}|[1-9]?\d)\.){3}(?:25[0-5]|2[0-4]\d|1\d{2}|[1-9]?\d)$'
    def run(self, df):
        source_ip_col=self.colname
        newdf = (
            df  # if it's an ip:
                .withColumn("source_ip", F.when(F.col(source_ip_col).rlike(self.ipv4_pattern), F.col(source_ip_col)))
                .withColumn("related_ip", F.when(F.col(source_ip_col).rlike(self.ipv4_pattern), F.array_union(F.col('related_ip'), F.array(F.col(source_ip_col)))))
                # if it's NOT an ip:
                .withColumn("source_domain", F.when(~F.col(source_ip_col).rlike(self.ipv4_pattern), F.col(source_ip_col)))
                .withColumn("related_hosts", F.when(~F.col(source_ip_col).rlike(self.ipv4_pattern), F.array_union(F.col('related_hosts'), F.array(F.col(source_ip_col)))))
        )
        newdf = self.ensure_column(newdf, 'source_address', default_value=F.col(source_ip_col))
        if self.remove_src:
            newdf = newdf.drop(source_ip_col)
        return newdf


class Append(PipelineComponent):
    """
    Append a column value to an array, optionally removing the original column
    """
    def __init__(self, src, dest, remove=True):
        self.src = src 
        self.dest = dest
        self.remove=remove
    def run(self, df):
        df = df.withColumn(self.dest, F.array_union(F.col(self.dest), F.array(F.col(self.src))))
        if self.remove:
            df = df.drop(self.src)
        return df

class InitECS(PipelineComponent):
    """
    Add empty values arrays to the dataframe for important ECS fields
    """
    def __init__(self):
        pass
    def run(self, df):
        newdf = df.withColumn('related_ip', F.array())\
                .withColumn('related_hosts', F.array())\
                .withColumn('related_hash', F.array())\
                .withColumn('related_user', F.array())
        return newdf

class Flatten(PipelineComponent):
    """
    Flatten nested structs/objects
    ie: 
        {"user": {"name": "john", "age": 30}
    becomes:
        {"user_name": "john", "user_age": 30}     
    """
    def __init__(self):
        pass
    def run(self, df):
        return self.expand_structs(df)

    def expand_structs(
        self,
        df: DataFrame,
        roots: Iterable[str] | None = None,   # which struct columns to expand; None = all
        sep: str = "_",                      # name joiner for nested fields
        arrays: str = "keep"                  # "keep" | "columns" | ("explode","colname")
    ) -> DataFrame:
        """
        Recursively expand struct columns into top-level columns:
        - For each struct field path like a.b.c -> creates column "a__b__c" (configurable sep)
        - Non-struct columns pass through unchanged
        - arrays:
            * "keep"    : leave array<struct> unchanged
            * "columns" : for array<struct{f1,f2,...}> create array<f1>, array<f2>, ...
            * ("explode","col") : EXPLODE_OUTER the given array<struct> col first, then expand (1 row per element)
        """
        def is_struct(dt: T.DataType) -> bool:
            return isinstance(dt, T.StructType)

        def is_array_of_struct(dt: T.DataType) -> bool:
            return isinstance(dt, T.ArrayType) and isinstance(dt.elementType, T.StructType)

        # optional explode-first path
        base_df = df
        if isinstance(arrays, tuple) and len(arrays) == 2 and arrays[0] == "explode":
            explode_col = arrays[1]
            base_df = base_df.withColumn(explode_col, F.explode_outer(F.col(explode_col)))
            arrays = "keep"  # subsequent handling treats remaining arrays as-is

        schema = base_df.schema
        chosen_roots = set(roots) if roots else {f.name for f in schema.fields if is_struct(f.dataType) or is_array_of_struct(f.dataType)}

        # recursively walk a struct type under a given root column name
        def walk_struct(root_col: str, stype: T.StructType, prefix: Tuple[str, ...]):
            for f in stype.fields:
                path = prefix + (f.name,)
                if is_struct(f.dataType):
                    yield from walk_struct(root_col, f.dataType, path)
                else:
                    yield path  # leaf path

        projections = []
        handled_roots = set()

        # pass-through non-chosen columns; we’ll add expanded leaves separately
        for f in schema.fields:
            name, dt = f.name, f.dataType
            if name in chosen_roots and (is_struct(dt) or is_array_of_struct(dt)):
                handled_roots.add(name)
                continue
            projections.append(F.col(name))

        # expand chosen struct roots
        for root in handled_roots:
            dt = schema[root].dataType
            if is_struct(dt):
                for path in walk_struct(root, dt, (root,)):
                    col_expr = F.col(".".join(path))  # safe: Spark handles backticks internally
                    out_name = sep.join(path)
                    projections.append(col_expr.alias(out_name))
            elif is_array_of_struct(dt):
                if arrays == "keep":
                    projections.append(F.col(root))
                elif arrays == "columns":
                    elem_struct: T.StructType = dt.elementType  # type: ignore
                    for sf in elem_struct.fields:
                        projections.append(
                            F.transform(F.col(root), lambda x: x.getField(sf.name)).alias(f"{root}{sep}{sf.name}")
                        )
                else:
                    raise ValueError("arrays must be 'keep', 'columns', or ('explode','colname')")

        return base_df.select(*projections)

def get_json_schema(df, colname, sample_frac=1.0, cap=10000):
    """
    This function runs spark's schema_of_json on a bunch of input rows that are json, 
    then iterates through them to merge them together into one schema that's compatible.
    If there are conflicting types, it will raise an error. 
    """

    # Collect distinct schema strings from multiple JSON rows
    def collect_schema_strings(df, json_col: str, sample_frac=1.0, cap=None):
        base = df.select(F.col(json_col))
        if sample_frac < 1.0:
            base = base.sample(False, sample_frac, seed=7)
        if cap:
            base = base.limit(cap)
        
        return [df.select(F.schema_of_json(r[0])).first()[0] for r in base.collect()]

    # Merge-with-check, raise on incompatibility
    _num_order = [T.ByteType, T.ShortType, T.IntegerType, T.LongType, T.FloatType, T.DoubleType]

    def _is_num(t):
        return any(isinstance(t, cls) for cls in _num_order) or isinstance(t, T.DecimalType)

    def _widen_numeric(a: T.DataType, b: T.DataType) -> T.DataType:
        if isinstance(a, T.DecimalType) or isinstance(b, T.DecimalType):
            pa, sa = (a.precision, a.scale) if isinstance(a, T.DecimalType) else (38, 18)
            pb, sb = (b.precision, b.scale) if isinstance(b, T.DecimalType) else (38, 18)
            return T.DecimalType(max(pa, pb), max(sa, sb))
        ra = next((i for i, c in enumerate(_num_order) if isinstance(a, c)), None)
        rb = next((i for i, c in enumerate(_num_order) if isinstance(b, c)), None)
        return _num_order[max(ra, rb)]()

    def merge_or_raise(a: T.DataType, b: T.DataType, path="root") -> T.DataType:
        # identical, cool
        if a == b:
            return a
        # if one is null, use the other
        if isinstance(a, T.NullType): return b
        if isinstance(b, T.NullType): return a

        # if there are two substructs, merge the subschemas
        if isinstance(a, T.StructType) and isinstance(b, T.StructType):
            left = {f.name: f for f in a.fields}
            right = {g.name: g for g in b.fields}
            all_names = sorted(set(left) | set(right))
            fields = []
            for name in all_names:
                if name in left and name in right:
                    merged_dt = merge_or_raise(left[name].dataType, right[name].dataType, f"{path}.{name}")
                    nullable = left[name].nullable or right[name].nullable
                    # keep left metadata by default
                    fields.append(T.StructField(name, merged_dt, nullable, left[name].metadata))
                elif name in left:
                    fields.append(left[name])
                else:
                    fields.append(right[name])
            return T.StructType(fields)

        # do elements of an array match?
        if isinstance(a, T.ArrayType) and isinstance(b, T.ArrayType):
            elem = merge_or_raise(a.elementType, b.elementType, f"{path}[]")
            return T.ArrayType(elem, a.containsNull or b.containsNull)

        # shouldn't need this: object keys must be strings in json
        if isinstance(a, T.MapType) and isinstance(b, T.MapType):
            if a.keyType != b.keyType:
                raise TypeError(f"Incompatible map keys at {path}: {a.keyType} vs {b.keyType}")
            val = merge_or_raise(a.valueType, b.valueType, f"{path}<value>")
            return T.MapType(a.keyType, val, a.valueContainsNull or b.valueContainsNull)

        # if an int type was too small, widen it
        if _is_num(a) and _is_num(b):
            return _widen_numeric(a, b)

        # raise an error for anything else
        raise TypeError(f"Incompatible types at {path}: {a} vs {b}")

    # tie it all together
    def infer_merged_schema(df, json_col: str, sample_frac=1.0, cap=None) -> T.StructType:
        ddl_list = collect_schema_strings(df, json_col, sample_frac, cap)
        if not ddl_list:
            return T.StructType([])
        structs = [T._parse_datatype_string(s) for s in ddl_list]  # each is a StructType
        return reduce(lambda acc, s: merge_or_raise(acc, s), structs)

    merged_schema = infer_merged_schema(df, colname, sample_frac=0.2, cap=cap)
    return merged_schema


class ParseJSON(PipelineComponent):
    """
    Parse a JSON column. This requires a schema.
    You can generate a schema with the helper function: get_json_schema().
    So the workflow might be:
    interactively you would:
        get a sample dataframe,
        extract the schema with get_json_schema()
        convert that schema to a string with schema.toDDL()
        embed that schema string in your ETL script
        use something like:
            from pyspark.sql.types import _parse_datatype_string
            spark_schema = _parse_datatype_string(schema_string)
        to convert it back from the string to a schema object.
        pass the schema object to this class
    """
    def __init__(self, json_col, schema, output_base='data'):
        self.json_col = json_col
        self.schema = schema
        self.output_base='data'

    def run(self, df):
        df_parsed = df.withColumn(self.output_base, F.from_json(self.json_col, self.schema))
        # this seems fishy - we want all the columns, not just output_base, right? 
        # needs testing...
        return df_parsed.select(f'{self.output_base}.*')
       

class SnakeCase(PipelineComponent):
    """
    Convert all column names from PascalCase or camelCase to snake_case 
    """
    def __init__(self):
        pass
    def run(self, df):
        new_cols = [self.camel_to_snake(c) for c in df.columns]
        return new_cols

class Set(PipelineComponent):
    """
    Simply set a new or existing column to a value
    """
    def __init__(self, col, value):
        self.col = col
        self.value = value

    def run(self, df):
        return df.withColumn(self.col, F.lit(self.value))

class Regex(PipelineComponent):
    """
    Parse `pattern` against `input_col`, produce an array of captured groups,
    and expand them to individual columns.

    - Driver pre-parse of regex: counts capture groups via Python re.
    - SQL-only: uses regexp_extract, array, element_at.
    - Optional `rename`: list of target column names for each capture group.
      If omitted, columns are named f"{input_col}_{i}" (1-based).
    - Optionally keeps the array column (set `out_array_col` to a name).
    """
    def __init__(self, input_col: str, pattern: str, output_cols: list[str] = []):
        self.pattern = pattern
        self.rx = re.compile(pattern)
        self.group_count = self.rx.groups
        self.input_col = input_col
        self.rename = output_cols
        if self.group_count == 0:
            raise ValueError('Regex: on capture groups')
        if self.rename and len(output_cols) != self.group_count:
            raise ValueError('Regex: number of dest columns provided does not match capture group count')

    def run(self, df):
        names = self.rename or [f"{self.input_col}_{i}" for i in range(1, self.group_count + 1)]
        for i in range(1, self.group_count + 1):
            name = names[i-1]
            # maybe refactor with df.select?
            df=df.withColumn(name, F.regexp_extract(F.col(self.input_col), self.pattern, i))

        return df

def build_spark(app_name: str = "S3DataFrameTemplate") -> SparkSession:
    """
    Build a SparkSession configured for S3 (s3a) and optionally MinIO.
    Uses the Hadoop S3A connector with sane defaults.
    """

    spark = (
        SparkSession.builder
        .appName("DeltaS3Session")
        .config("spark.executor.memory", "4g")
        .config("spark.driver.memory", "1g")
        # .config("spark.executor.instances", "10")   # number of executors
        .config(
            "spark.jars.packages",
            ",".join([
                "io.delta:delta-spark_2.13:4.0.0",
                "org.apache.hadoop:hadoop-aws:3.4.1",
                # "software.amazon.awssdk:sdk-core:2.24.6",
                # "software.amazon.awssdk:utils:2.24.6",
                # "software.amazon.awssdk:s3:2.24.6",
                # "software.amazon.awssdk:sts:2.24.6",
                # "software.amazon.awssdk:auth:2.24.6",
                # "software.amazon.awssdk:regions:2.24.6",
                # "software.amazon.awssdk:apache-client:2.24.6",
            ]),
        )
        # Delta setup
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")

        # Driver / RPC / Result sizes
        .config("spark.task.maxDirectResultSize", "16m")
        .config("spark.rpc.message.maxSize", "256")
        .config("spark.driver.maxResultSize", "2g")
        .getOrCreate()
    )
    return spark

if __name__ == "__main__":
    spark = build_spark()

    # set ip blocks for joining...
    blocks4 = (spark.read.option("header","true").csv("/Users/aaron/Downloads/GeoIP2-City-CSV_Example/GeoIP2-City-Blocks-IPv4.csv"))
    b4 = (blocks4
        .withColumn("base_ip", F.split("network","/").getItem(0))
        .withColumn("mask"   , F.split("network","/").getItem(1).cast("int"))
        .withColumn("start_ip_num", (
            F.shiftleft(F.split(F.col('base_ip'), r"\.")[0],24).cast("long") +
            F.shiftleft(F.split(F.col('base_ip'), r"\.")[1],16).cast("long") +
            F.shiftleft(F.split(F.col('base_ip'), r"\.")[2],8).cast("long") +
            F.shiftleft(F.split(F.col('base_ip'), r"\.")[3],0).cast("long")
            ).cast("long"))
        .withColumn("host_bits", F.expr("32 - mask"))
        .withColumn("range_size", F.expr("CASE WHEN host_bits = 32 THEN 1 ELSE pow(2, host_bits) END").cast('long'))
        .withColumn("end_ip_num", F.expr("start_ip_num + range_size - 1").cast('long'))
    )

    locs = (spark.read.option("header","true").csv("/Users/aaron/Downloads/GeoIP2-City-CSV_Example/GEoIP2-City-Locations-en.csv"))
    geoip_df = b4.join(locs, 'geoname_id')
    
    spark.sql("SELECT 1").show()
