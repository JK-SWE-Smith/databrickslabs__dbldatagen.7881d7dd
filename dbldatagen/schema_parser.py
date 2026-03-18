# See the License for the specific language governing permissions and
# limitations under the License.
#

"""
This file defines the `SchemaParser` class
"""

import re
import pyparsing as pp
from pyspark.sql.types import (
    LongType,
    FloatType,
    IntegerType,
    StringType,
    DoubleType,
    BooleanType,
    ShortType,
    TimestampType,
    DateType,
    DecimalType,
    ByteType,
    BinaryType,
    StructField,
    StructType,
    MapType,
    ArrayType,
)


class SchemaParser(object):
    """SchemaParser class

    Creates pyspark SQL datatype from string
    """

    _type_parser = None

    @classmethod
    def getTypeDefinitionParser(cls):
        """
        Define a pyparsing based parser for Spark SQL type definitions

        Allowable constructs for generated type parser are:
         * `string`, `varchar`, `char`, `nvarchar`,
         * `int`, `integer`,
         * `bigint`, `long`,
         * `bool`, `boolean`,
         * `smallint`, `short`
         * `binary`
         * `tinyint`, `byte`
         * `date`
         * `timestamp`, `datetime`,
         * `double`, `float`, `date`, `short`, `byte`,
         * `decimal` or `decimal(p)` or `decimal(p, s)` or `number(p, s)`
         * `map<type1, type2>` where type1 and type2 are type definitions of form accepted by parser
         * `array<type1>` where type1 is type definitions of form accepted by parser
         * `struct<a:binary, b:int, c:float>`

         Type definitions may be nested recursively - for example, the following are valid type definitions:
         * `array<array<int>>
         * `struct<a:array<int>, b:int, c:float>`
         * `map<string, struct<a:array<int>, b:int, c:float>>`

        :return: parser

        See the package pyparsing for details of how the parser mechanism works
        `https://pypi.org/project/pyparsing/`
        """
        # Forward declaration for recursive parsing
        type_parser = pp.Forward()
    
        # Define simple types as keywords
        string_type = pp.Keyword("string") | pp.Keyword("varchar") | pp.Keyword("char") | pp.Keyword("nvarchar")
        string_type.setParseAction(lambda s, l, t: ["string"])
    
        int_type = pp.Keyword("int") | pp.Keyword("integer")
        int_type.setParseAction(lambda s, l, t: ["int"])
    
        bigint_type = pp.Keyword("bigint") | pp.Keyword("long")
        bigint_type.setParseAction(lambda s, l, t: ["bigint"])
    
        boolean_type = pp.Keyword("boolean") | pp.Keyword("bool")
        boolean_type.setParseAction(lambda s, l, t: ["boolean"])
    
        binary_type = pp.Keyword("binary")
        binary_type.setParseAction(lambda s, l, t: ["binary"])
    
        timestamp_type = pp.Keyword("timestamp") | pp.Keyword("datetime")
        timestamp_type.setParseAction(lambda s, l, t: ["timestamp"])
    
        double_type = pp.Keyword("double")
        double_type.setParseAction(lambda s, l, t: ["double"])
    
        float_type = pp.Keyword("float")
        float_type.setParseAction(lambda s, l, t: ["float"])
    
        date_type = pp.Keyword("date")
        date_type.setParseAction(lambda s, l, t: ["date"])
    
        smallint_type = pp.Keyword("smallint") | pp.Keyword("short")
        smallint_type.setParseAction(lambda s, l, t: ["smallint"])
    
        tinyint_type = pp.Keyword("tinyint") | pp.Keyword("byte")
        tinyint_type.setParseAction(lambda s, l, t: ["tinyint"])
    
        # Decimal type with optional precision and scale
        decimal_type = pp.Keyword("decimal") | pp.Keyword("number")
        decimal_type.setParseAction(lambda s, l, t: ["decimal"])
    
        decimal_with_params = (pp.Keyword("decimal") | pp.Keyword("number")) + pp.Literal("(").suppress() + pp.Word(pp.nums) + pp.Literal(")").suppress()
        decimal_with_params.setParseAction(lambda s, l, t: ["decimal", t[1]])
    
        decimal_with_scale = (pp.Keyword("decimal") | pp.Keyword("number")) + pp.Literal("(").suppress() + pp.Word(pp.nums) + pp.Literal(",").suppress() + pp.Word(pp.nums) + pp.Literal(")").suppress()
        decimal_with_scale.setParseAction(lambda s, l, t: ["decimal", t[1], t[2]])
    
        # Struct field: name:type
        struct_field = pp.Word(pp.alphas, pp.alphanums + "_") + pp.Literal(":").suppress() + type_parser
        struct_field.setParseAction(lambda s, l, t: [t[0], t[1]])
    
        # Struct type: struct<field1:type1, field2:type2, ...>
        struct_type = pp.Keyword("struct") + pp.Literal("<").suppress() + pp.delimitedList(struct_field) + pp.Literal(">").suppress()
        struct_type.setParseAction(lambda s, l, t: ["struct", t[1]])
    
        # Array type: array<type>
        array_type = pp.Keyword("array") + pp.Literal("<").suppress() + type_parser + pp.Literal(">").suppress()
        array_type.setParseAction(lambda s, l, t: ["array", t[1]])
    
        # Map type: map<type1, type2>
        map_type = pp.Keyword("map") + pp.Literal("<").suppress() + type_parser + pp.Literal(",").suppress() + type_parser + pp.Literal(">").suppress()
        map_type.setParseAction(lambda s, l, t: ["map", t[1], t[2]])
    
        # Combine all type parsers
        type_parser << (decimal_with_scale ^ decimal_with_params ^ decimal_type ^ 
                        struct_type ^ map_type ^ array_type ^
                        string_type ^ int_type ^ bigint_type ^ boolean_type ^ 
                        binary_type ^ timestamp_type ^ double_type ^ float_type ^ 
                        date_type ^ smallint_type ^ tinyint_type)
    
        return type_parser

    @classmethod
    def _parse_ast(cls, ast):
        """
        Parse Abstract Syntax Tree generated from earlier parse
        :param ast: AST generated by parsing type definition
        :return: Pyspark Type Definition - e.g StringType() etc
        """
        assert len(ast) > 0, "AST tree must contain elements"

        first_token = ast[0]

        if first_token == "string":
            retval = StringType()
        elif first_token == "int":
            retval = IntegerType()
        elif first_token == "bigint":
            retval = LongType()
        elif first_token == "boolean":
            retval = BooleanType()
        elif first_token == "binary":
            retval = BinaryType()
        elif first_token == "timestamp":
            retval = TimestampType()
        elif first_token == "decimal":
            if len(ast) == 1:
                retval = DecimalType(10, 0)
            # note if `decimal(10)` is passed, parser will expand to `decimal(10,0)`
            # so there is no need to handle case here len(ast) == 2
            elif len(ast) == 3:
                retval = DecimalType(int(ast[1]), int(ast[2]))
            else:
                raise ValueError(f"Cannot parse decimal type {list(ast)}")
        elif first_token == "double":
            retval = DoubleType()
        elif first_token == "float":
            retval = FloatType()
        elif first_token == "date":
            retval = DateType()
        elif first_token == "smallint":
            retval = ShortType()
        elif first_token == "tinyint":
            retval = ByteType()
        elif first_token == "interval":
            raise ValueError("Interval is invalid type for field definition")
        elif first_token == "array":
            try:
                assert len(ast) == 2, "array must have nested type"
                inner_type = cls._parse_ast(ast[1])
                retval = ArrayType(inner_type)
            except Exception as e:
                raise ValueError(f"Could not construct array type definition due to `{e}`") from e
        elif first_token == "map":
            try:
                assert len(ast) == 3, "map must have 2 inner types"
                inner_type1 = cls._parse_ast(ast[1])
                inner_type2 = cls._parse_ast(ast[2])
                retval = MapType(inner_type1, inner_type2)
            except Exception as e:
                raise ValueError(f"Could not construct map type definition due to `{e}`") from e
        elif first_token == "struct":
            try:
                assert len(ast) == 2, f"struct must have nested list of fields : {len(ast)}"
                field_list_defns = ast[1]
                fields = []
                assert len(field_list_defns) > 0, "field list must be non-empty"

                for field_defn in field_list_defns:
                    field_name = field_defn[0]
                    field_type = cls._parse_ast(field_defn[1])
                    fields.append(StructField(field_name, field_type))
                retval = StructType(fields)
            except Exception as e:
                raise ValueError(f"Could not construct struct type definition due to `{e}`") from e
        else:
            raise ValueError(f" Invalid or unsupported type `{first_token}` found while processing `{list(ast)}`")
        return retval

    @classmethod
    def columnTypeFromString(cls, type_string):
        """Generate a Spark SQL data type from a string

        Allowable options for `type_string` parameter are:
         * `string`, `varchar`, `char`, `nvarchar`,
         * `int`, `integer`,
         * `bigint`, `long`,
         * `bool`, `boolean`,
         * `smallint`, `short`
         * `binary`
         * `tinyint`, `byte`
         * `date`
         * `timestamp`, `datetime`,
         * `double`, `float`, `date`, `short`, `byte`,
         * `decimal` or `decimal(p)` or `decimal(p, s)` or `number(p, s)`
         * `map<type1, type2>` where type1 and type2 are type definitions of form accepted by parser
         * `array<type1>` where type1 is type definitions of form accepted by parser
         * `struct<a:binary, b:int, c:float>`

         Type definitions may be nested recursively - for example, the following are valid type definitions:
         * `array<array<int>>
         * `struct<a:array<int>, b:int, c:float>`
         * `map<string, struct<a:array<int>, b:int, c:float>>`

        :param type_string: String representation of SQL type such as 'integer' etc.
        :returns: Spark SQL type
        """
        assert type_string is not None, "`type_string` must be specified"

        parser = cls.getTypeDefinitionParser()

        # generate abstract syntax tree (AST) from parsed definition
        try:
            ast = parser.parseString(type_string)
        except Exception as e:
            raise ValueError(f"Invalid type definition `{type_string}`", e) from e

        type_construct = cls._parse_ast(ast)

        return type_construct

    @classmethod
    def _cleanseSQL(cls, sql_string):
        """Cleanse sql string removing string literals so that they are not considered as part of potential column
            references
        :param sql_string: String representation of SQL expression
        :returns: cleansed string

        Any strings identified are replaced with `' '`
        """
        assert sql_string is not None, "`sql_string` must be specified"

        # skip over quoted identifiers even if they contain quotes
        quoted_ident = pp.QuotedString(quoteChar="`", escQuote="``")
        quoted_ident.setParseAction(lambda s, loc, toks: f"`{toks[0]}`")

        stringForm1 = pp.Literal('r') + pp.QuotedString(quoteChar="'")
        stringForm2 = pp.Literal('r') + pp.QuotedString(quoteChar='"')
        stringForm3 = pp.QuotedString(quoteChar="'", escQuote=r"\'")
        stringForm4 = pp.QuotedString(quoteChar='"', escQuote=r'\"')
        stringForm = stringForm1 ^ stringForm2 ^ stringForm3 ^ stringForm4
        stringForm.setParseAction(lambda s, loc, toks: "' '")

        parser = quoted_ident ^ stringForm

        transformed_string = parser.transformString(sql_string)

        return transformed_string

    @classmethod
    def columnsReferencesFromSQLString(cls, sql_string, filterItems=None):
        """Generate a list of possible column references from a SQL string

        This method finds all condidate references to SQL columnn ids in the string

        To avoid the overhead of a full SQL parser, the implementation will simply look for possible field names

        Further improvements may eliminate some common syntax but in current form, reserved words will
        also be returned as possible column references.

        So any uses of this must not assume that all possible references are valid column references

        :param sql_string: String representation of SQL expression
        :param filterItems: filter results to only results in items listed
        :returns: list of possible column references
        """
        assert sql_string is not None, "`sql_string` must be specified"
        assert filterItems is None or isinstance(filterItems, (list, set))

        cleansed_sql_string = cls._cleanseSQL(sql_string)

        ident = pp.Word(pp.alphas, pp.alphanums + "_") | pp.QuotedString(quoteChar="`", escQuote="``")
        parser = ident

        references = parser.searchString(cleansed_sql_string)

        results = set([item for sublist in references for item in sublist])

        if filterItems is not None:
            filtered_results = results.intersection(set(filterItems))
            return list(filtered_results)
        else:
            return list(results)

    @classmethod
    def parseCreateTable(cls, sparkSession, source_schema):
        """Parse a schema from a schema string

        :param sparkSession: spark session to use
        :param source_schema: should be a table definition minus the create table statement
        :returns: Spark SQL schema instance
        """
        assert source_schema is not None, "`source_schema` must be specified"
        assert sparkSession is not None, "`sparkSession` must be specified"
        lines = [x.strip() for x in source_schema.split("\n") if x is not None]
        table_defn = " ".join(lines)

        # get table name from s
        table_name_match = re.search(
            r"^\s*create\s*(temporary\s*)?table\s*([a-zA-Z0-9_]*)\s*(\(.*)$", table_defn, flags=re.IGNORECASE
        )

        if table_name_match:
            table_name = table_name_match.group(2)
            table_body = table_name_match.group(3)
        else:
            raise ValueError("Table name could not be found")

        sparkSession.sql(f"create temporary table {table_name}{table_body}using csv")

        result = sparkSession.sql(f"select * from {table_name}")
        result.printSchema()
        result_schema = result.schema

        sparkSession.sql(f"drop table {table_name}")

        return result_schema
