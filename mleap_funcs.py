"""مولّد تلقائياً — مكتبة mleap لـ APL.

مكتبة mleap للغة APL.

كل الأسماء وُلّدت آلياً من معرّفات الحزمة الحقيقية mleap، وتُرجم كل اسم إلى مسار
Python كامل. كل عنصر يشير إلى كائن Python حقيقي في الحزمة.
"""

import re

MLEAP_FUNCS = {
    "مليب_بوندل_سيرياليز_M_ليب_ديسيرياليزير": "mleap.bundle.serialize.MLeapDeserializer",
    "مليب_بوندل_سيرياليز_M_ليب_ديسيرياليزير_ديسيرياليز_سينجل_ينبوت_اوتبوت": "mleap.bundle.serialize.MLeapDeserializer.deserialize_single_input_output",
    "مليب_بوندل_سيرياليز_M_ليب_ديسيرياليزير_ديسيرياليز_فروم_بوندل": "mleap.bundle.serialize.MLeapDeserializer.deserialize_from_bundle",
    "مليب_بوندل_سيرياليز_M_ليب_سيرياليزير": "mleap.bundle.serialize.MLeapSerializer",
    "مليب_بوندل_سيرياليز_M_ليب_سيرياليزير_جلب_مليب_موديل": "mleap.bundle.serialize.MLeapSerializer.get_mleap_model",
    "مليب_بوندل_سيرياليز_M_ليب_سيرياليزير_جلب_مليب_نود": "mleap.bundle.serialize.MLeapSerializer.get_mleap_node",
    "مليب_بوندل_سيرياليز_M_ليب_سيرياليزير_سيرياليز": "mleap.bundle.serialize.MLeapSerializer.serialize",
    "مليب_بوندل_سيرياليز_فيكتور": "mleap.bundle.serialize.Vector",
    "مليب_بيسبارك_بي_2_سكالا_جفم_سكالا_وبجيكت": "mleap.pyspark.py2scala.jvm_scala_object",
    "مليب_بيسبارك_بي_2_سكالا_سكالا_لاشيء": "mleap.pyspark.py2scala.ScalaNone",
    "مليب_بيسبارك_بي_2_سكالا_سوم": "mleap.pyspark.py2scala.Some",
    "مليب_بيسبارك_سبارك_سوبورت_ديسيرياليز_فروم_بوندل": "mleap.pyspark.spark_support.deserializeFromBundle",
    "مليب_بيسبارك_سبارك_سوبورت_سيرياليز_إلى_بوندل": "mleap.pyspark.spark_support.serializeToBundle",
    "مليب_بيسبارك_سبارك_سوبورت_سيمبل_سبارك_سيرياليزير": "mleap.pyspark.spark_support.SimpleSparkSerializer",
    "مليب_بيسبارك_سبارك_سوبورت_سيمبل_سبارك_سيرياليزير_ديسيرياليز_فروم_بوندل": "mleap.pyspark.spark_support.SimpleSparkSerializer.deserializeFromBundle",
    "مليب_بيسبارك_سبارك_سوبورت_سيمبل_سبارك_سيرياليزير_سيرياليز_إلى_بوندل": "mleap.pyspark.spark_support.SimpleSparkSerializer.serializeToBundle",
    "مليب_بيسبارك_فيتور_ماث_بيناري_بيناري_وبيراتيون": "mleap.pyspark.feature.math_binary.BinaryOperation",
    "مليب_بيسبارك_فيتور_ماث_بيناري_ماث_بيناري": "mleap.pyspark.feature.math_binary.MathBinary",
    "مليب_بيسبارك_فيتور_ماث_بيناري_ماث_بيناري_ضبط_اوتبوت_كول": "mleap.pyspark.feature.math_binary.MathBinary.setOutputCol",
    "مليب_بيسبارك_فيتور_ماث_بيناري_ماث_بيناري_ضبط_بارامس": "mleap.pyspark.feature.math_binary.MathBinary.setParams",
    "مليب_بيسبارك_فيتور_ماث_بيناري_ماث_بيناري_ضبط_ينبوت_A": "mleap.pyspark.feature.math_binary.MathBinary.setInputA",
    "مليب_بيسبارك_فيتور_ماث_بيناري_ماث_بيناري_ضبط_ينبوت_B": "mleap.pyspark.feature.math_binary.MathBinary.setInputB",
    "مليب_بيسبارك_فيتور_ماث_وناري_ماث_وناري": "mleap.pyspark.feature.math_unary.MathUnary",
    "مليب_بيسبارك_فيتور_ماث_وناري_ماث_وناري_ضبط_اوتبوت_كول": "mleap.pyspark.feature.math_unary.MathUnary.setOutputCol",
    "مليب_بيسبارك_فيتور_ماث_وناري_ماث_وناري_ضبط_بارامس": "mleap.pyspark.feature.math_unary.MathUnary.setParams",
    "مليب_بيسبارك_فيتور_ماث_وناري_ماث_وناري_ضبط_ينبوت_كول": "mleap.pyspark.feature.math_unary.MathUnary.setInputCol",
    "مليب_بيسبارك_فيتور_ماث_وناري_وناري_وبيراتيون": "mleap.pyspark.feature.math_unary.UnaryOperation",
    "مليب_بيسبارك_فيتور_نص_طبّق_نص_طبّق": "mleap.pyspark.feature.string_map.StringMap",
    "مليب_بيسبارك_فيتور_نص_طبّق_نص_طبّق_ضبط_اوتبوت_كول": "mleap.pyspark.feature.string_map.StringMap.setOutputCol",
    "مليب_بيسبارك_فيتور_نص_طبّق_نص_طبّق_ضبط_بارامس": "mleap.pyspark.feature.string_map.StringMap.setParams",
    "مليب_بيسبارك_فيتور_نص_طبّق_نص_طبّق_ضبط_ينبوت_كول": "mleap.pyspark.feature.string_map.StringMap.setInputCol",
    "مليب_بيسبارك_فيتور_نص_طبّق_نص_طبّق_فروم_داتافرام": "mleap.pyspark.feature.string_map.StringMap.from_dataframe",
    "مليب_سكليرن_أساس_ديسيرياليز_فروم_بوندل": "mleap.sklearn.base.deserialize_from_bundle",
    "مليب_سكليرن_أساس_سيرياليز_إلى_بوندل": "mleap.sklearn.base.serialize_to_bundle",
    "مليب_سكليرن_أساس_سيمبل_سيرياليزير": "mleap.sklearn.base.SimpleSerializer",
    "مليب_سكليرن_أساس_سيمبل_سيرياليزير_ديسيرياليز_فروم_بوندل": "mleap.sklearn.base.SimpleSerializer.deserialize_from_bundle",
    "مليب_سكليرن_أساس_سيمبل_سيرياليزير_سيرياليز_إلى_بوندل": "mleap.sklearn.base.SimpleSerializer.serialize_to_bundle",
    "مليب_سكليرن_أساس_سيمبل_سيرياليزير_ضبط_بريديكتيون_كولومن": "mleap.sklearn.base.SimpleSerializer.set_prediction_column",
    "مليب_سكليرن_أساس_سيمبل_سيرياليزير_ضبط_ينبوت_فيتوريس": "mleap.sklearn.base.SimpleSerializer.set_input_features",
    "مليب_سكليرن_أساس_مليب_ينيت": "mleap.sklearn.base.mleap_init",
    "مليب_سكليرن_بريبروسيسينج_بيانات_ND_اري_إلى_بيانات_فرام": "mleap.sklearn.preprocessing.data.NDArrayToDataFrame",
    "مليب_سكليرن_بريبروسيسينج_بيانات_ND_اري_إلى_بيانات_فرام_ترانسفورم": "mleap.sklearn.preprocessing.data.NDArrayToDataFrame.transform",
    "مليب_سكليرن_بريبروسيسينج_بيانات_ND_اري_إلى_بيانات_فرام_جلب_مليب_موديل": "mleap.sklearn.preprocessing.data.NDArrayToDataFrame.get_mleap_model",
    "مليب_سكليرن_بريبروسيسينج_بيانات_ND_اري_إلى_بيانات_فرام_جلب_مليب_نود": "mleap.sklearn.preprocessing.data.NDArrayToDataFrame.get_mleap_node",
    "مليب_سكليرن_بريبروسيسينج_بيانات_ND_اري_إلى_بيانات_فرام_ضبط_فيت_ريكويست": "mleap.sklearn.preprocessing.data.NDArrayToDataFrame.set_fit_request",
    "مليب_سكليرن_بريبروسيسينج_بيانات_ND_اري_إلى_بيانات_فرام_فيت": "mleap.sklearn.preprocessing.data.NDArrayToDataFrame.fit",
    "مليب_سكليرن_بريبروسيسينج_بيانات_ND_اري_إلى_بيانات_فرام_فيت_ترانسفورم": "mleap.sklearn.preprocessing.data.NDArrayToDataFrame.fit_transform",
    "مليب_سكليرن_بريبروسيسينج_بيانات_أدنى_أقصى_سكالير_سيرياليزير": "mleap.sklearn.preprocessing.data.MinMaxScalerSerializer",
    "مليب_سكليرن_بريبروسيسينج_بيانات_أدنى_أقصى_سكالير_سيرياليزير_ديسيرياليز_فروم_بوندل": "mleap.sklearn.preprocessing.data.MinMaxScalerSerializer.deserialize_from_bundle",
    "مليب_سكليرن_بريبروسيسينج_بيانات_أدنى_أقصى_سكالير_سيرياليزير_سيرياليز_إلى_بوندل": "mleap.sklearn.preprocessing.data.MinMaxScalerSerializer.serialize_to_bundle",
    "مليب_سكليرن_بريبروسيسينج_بيانات_إلى_دينس": "mleap.sklearn.preprocessing.data.ToDense",
    "مليب_سكليرن_بريبروسيسينج_بيانات_إلى_دينس_ترانسفورم": "mleap.sklearn.preprocessing.data.ToDense.transform",
    "مليب_سكليرن_بريبروسيسينج_بيانات_إلى_دينس_جلب_مليب_موديل": "mleap.sklearn.preprocessing.data.ToDense.get_mleap_model",
    "مليب_سكليرن_بريبروسيسينج_بيانات_إلى_دينس_جلب_مليب_نود": "mleap.sklearn.preprocessing.data.ToDense.get_mleap_node",
    "مليب_سكليرن_بريبروسيسينج_بيانات_إلى_دينس_ضبط_فيت_ريكويست": "mleap.sklearn.preprocessing.data.ToDense.set_fit_request",
    "مليب_سكليرن_بريبروسيسينج_بيانات_إلى_دينس_فيت": "mleap.sklearn.preprocessing.data.ToDense.fit",
    "مليب_سكليرن_بريبروسيسينج_بيانات_إلى_دينس_فيت_ترانسفورم": "mleap.sklearn.preprocessing.data.ToDense.fit_transform",
    "مليب_سكليرن_بريبروسيسينج_بيانات_بيناريزير_سيرياليزير": "mleap.sklearn.preprocessing.data.BinarizerSerializer",
    "مليب_سكليرن_بريبروسيسينج_بيانات_بيناريزير_سيرياليزير_ديسيرياليز_فروم_بوندل": "mleap.sklearn.preprocessing.data.BinarizerSerializer.deserialize_from_bundle",
    "مليب_سكليرن_بريبروسيسينج_بيانات_بيناريزير_سيرياليزير_سيرياليز_إلى_بوندل": "mleap.sklearn.preprocessing.data.BinarizerSerializer.serialize_to_bundle",
    "مليب_سكليرن_بريبروسيسينج_بيانات_ديسيرياليز_فروم_بوندل": "mleap.sklearn.preprocessing.data.deserialize_from_bundle",
    "مليب_سكليرن_بريبروسيسينج_بيانات_ريشاب_اري_إلى_N_1": "mleap.sklearn.preprocessing.data.ReshapeArrayToN1",
    "مليب_سكليرن_بريبروسيسينج_بيانات_ريشاب_اري_إلى_N_1_ترانسفورم": "mleap.sklearn.preprocessing.data.ReshapeArrayToN1.transform",
    "مليب_سكليرن_بريبروسيسينج_بيانات_ريشاب_اري_إلى_N_1_ضبط_فيت_ريكويست": "mleap.sklearn.preprocessing.data.ReshapeArrayToN1.set_fit_request",
    "مليب_سكليرن_بريبروسيسينج_بيانات_ريشاب_اري_إلى_N_1_فيت": "mleap.sklearn.preprocessing.data.ReshapeArrayToN1.fit",
    "مليب_سكليرن_بريبروسيسينج_بيانات_ريشاب_اري_إلى_N_1_فيت_ترانسفورم": "mleap.sklearn.preprocessing.data.ReshapeArrayToN1.fit_transform",
    "مليب_سكليرن_بريبروسيسينج_بيانات_ستاندارد_سكالير_سيرياليزير": "mleap.sklearn.preprocessing.data.StandardScalerSerializer",
    "مليب_سكليرن_بريبروسيسينج_بيانات_ستاندارد_سكالير_سيرياليزير_ديسيرياليز_فروم_بوندل": "mleap.sklearn.preprocessing.data.StandardScalerSerializer.deserialize_from_bundle",
    "مليب_سكليرن_بريبروسيسينج_بيانات_ستاندارد_سكالير_سيرياليزير_سيرياليز_إلى_بوندل": "mleap.sklearn.preprocessing.data.StandardScalerSerializer.serialize_to_bundle",
    "مليب_سكليرن_بريبروسيسينج_بيانات_سيرياليز_إلى_بوندل": "mleap.sklearn.preprocessing.data.serialize_to_bundle",
    "مليب_سكليرن_بريبروسيسينج_بيانات_سيمبل_سيرياليزير": "mleap.sklearn.preprocessing.data.SimpleSerializer",
    "مليب_سكليرن_بريبروسيسينج_بيانات_سيمبل_سيرياليزير_ديسيرياليز_فروم_بوندل": "mleap.sklearn.preprocessing.data.SimpleSerializer.deserialize_from_bundle",
    "مليب_سكليرن_بريبروسيسينج_بيانات_سيمبل_سيرياليزير_سيرياليز_إلى_بوندل": "mleap.sklearn.preprocessing.data.SimpleSerializer.serialize_to_bundle",
    "مليب_سكليرن_بريبروسيسينج_بيانات_سيمبل_سيرياليزير_ضبط_اوتبوت_فيتوريس": "mleap.sklearn.preprocessing.data.SimpleSerializer.set_output_features",
    "مليب_سكليرن_بريبروسيسينج_بيانات_سيمبل_سيرياليزير_ضبط_ينبوت_فيتوريس": "mleap.sklearn.preprocessing.data.SimpleSerializer.set_input_features",
    "مليب_سكليرن_بريبروسيسينج_بيانات_فيتور_يكستراكتور": "mleap.sklearn.preprocessing.data.FeatureExtractor",
    "مليب_سكليرن_بريبروسيسينج_بيانات_فيتور_يكستراكتور_اسيجن_ينبوت_شابيس": "mleap.sklearn.preprocessing.data.FeatureExtractor.assign_input_shapes",
    "مليب_سكليرن_بريبروسيسينج_بيانات_فيتور_يكستراكتور_ترانسفورم": "mleap.sklearn.preprocessing.data.FeatureExtractor.transform",
    "مليب_سكليرن_بريبروسيسينج_بيانات_فيتور_يكستراكتور_جلب_ينبوت_فيتوريس": "mleap.sklearn.preprocessing.data.FeatureExtractor.get_input_features",
    "مليب_سكليرن_بريبروسيسينج_بيانات_فيتور_يكستراكتور_سيرياليز_إلى_بوندل": "mleap.sklearn.preprocessing.data.FeatureExtractor.serialize_to_bundle",
    "مليب_سكليرن_بريبروسيسينج_بيانات_فيتور_يكستراكتور_ضبط_ترانسفورم_ريكويست": "mleap.sklearn.preprocessing.data.FeatureExtractor.set_transform_request",
    "مليب_سكليرن_بريبروسيسينج_بيانات_فيتور_يكستراكتور_فيت": "mleap.sklearn.preprocessing.data.FeatureExtractor.fit",
    "مليب_سكليرن_بريبروسيسينج_بيانات_فيتور_يكستراكتور_فيت_ترانسفورم": "mleap.sklearn.preprocessing.data.FeatureExtractor.fit_transform",
    "مليب_سكليرن_بريبروسيسينج_بيانات_كثير_حدود_يكسبانسيون_سيرياليزير": "mleap.sklearn.preprocessing.data.PolynomialExpansionSerializer",
    "مليب_سكليرن_بريبروسيسينج_بيانات_كثير_حدود_يكسبانسيون_سيرياليزير_ديسيرياليز_فروم_بوندل": "mleap.sklearn.preprocessing.data.PolynomialExpansionSerializer.deserialize_from_bundle",
    "مليب_سكليرن_بريبروسيسينج_بيانات_كثير_حدود_يكسبانسيون_سيرياليزير_سيرياليز_إلى_بوندل": "mleap.sklearn.preprocessing.data.PolynomialExpansionSerializer.serialize_to_bundle",
    "مليب_سكليرن_بريبروسيسينج_بيانات_لابيل_ينكودير": "mleap.sklearn.preprocessing.data.LabelEncoder",
    "مليب_سكليرن_بريبروسيسينج_بيانات_لابيل_ينكودير_ترانسفورم": "mleap.sklearn.preprocessing.data.LabelEncoder.transform",
    "مليب_سكليرن_بريبروسيسينج_بيانات_لابيل_ينكودير_ديسيرياليز_فروم_بوندل": "mleap.sklearn.preprocessing.data.LabelEncoder.deserialize_from_bundle",
    "مليب_سكليرن_بريبروسيسينج_بيانات_لابيل_ينكودير_سيرياليز_إلى_بوندل": "mleap.sklearn.preprocessing.data.LabelEncoder.serialize_to_bundle",
    "مليب_سكليرن_بريبروسيسينج_بيانات_لابيل_ينكودير_فيت": "mleap.sklearn.preprocessing.data.LabelEncoder.fit",
    "مليب_سكليرن_بريبروسيسينج_بيانات_لابيل_ينكودير_فيت_ترانسفورم": "mleap.sklearn.preprocessing.data.LabelEncoder.fit_transform",
    "مليب_سكليرن_بريبروسيسينج_بيانات_لابيل_ينكودير_ينفيرس_ترانسفورم": "mleap.sklearn.preprocessing.data.LabelEncoder.inverse_transform",
    "مليب_سكليرن_بريبروسيسينج_بيانات_ماث_بيناري": "mleap.sklearn.preprocessing.data.MathBinary",
    "مليب_سكليرن_بريبروسيسينج_بيانات_ماث_بيناري_ترانسفورم": "mleap.sklearn.preprocessing.data.MathBinary.transform",
    "مليب_سكليرن_بريبروسيسينج_بيانات_ماث_بيناري_ديسيرياليز_فروم_بوندل": "mleap.sklearn.preprocessing.data.MathBinary.deserialize_from_bundle",
    "مليب_سكليرن_بريبروسيسينج_بيانات_ماث_بيناري_سيرياليز_إلى_بوندل": "mleap.sklearn.preprocessing.data.MathBinary.serialize_to_bundle",
    "مليب_سكليرن_بريبروسيسينج_بيانات_ماث_بيناري_فيت": "mleap.sklearn.preprocessing.data.MathBinary.fit",
    "مليب_سكليرن_بريبروسيسينج_بيانات_ماث_بيناري_فيت_ترانسفورم": "mleap.sklearn.preprocessing.data.MathBinary.fit_transform",
    "مليب_سكليرن_بريبروسيسينج_بيانات_ماث_وناري": "mleap.sklearn.preprocessing.data.MathUnary",
    "مليب_سكليرن_بريبروسيسينج_بيانات_ماث_وناري_ترانسفورم": "mleap.sklearn.preprocessing.data.MathUnary.transform",
    "مليب_سكليرن_بريبروسيسينج_بيانات_ماث_وناري_ديسيرياليز_فروم_بوندل": "mleap.sklearn.preprocessing.data.MathUnary.deserialize_from_bundle",
    "مليب_سكليرن_بريبروسيسينج_بيانات_ماث_وناري_سيرياليز_إلى_بوندل": "mleap.sklearn.preprocessing.data.MathUnary.serialize_to_bundle",
    "مليب_سكليرن_بريبروسيسينج_بيانات_ماث_وناري_فيت": "mleap.sklearn.preprocessing.data.MathUnary.fit",
    "مليب_سكليرن_بريبروسيسينج_بيانات_ماث_وناري_فيت_ترانسفورم": "mleap.sklearn.preprocessing.data.MathUnary.fit_transform",
    "مليب_سكليرن_بريبروسيسينج_بيانات_مليب_ينيت": "mleap.sklearn.preprocessing.data.mleap_init",
    "مليب_سكليرن_بريبروسيسينج_بيانات_نص_طبّق": "mleap.sklearn.preprocessing.data.StringMap",
    "مليب_سكليرن_بريبروسيسينج_بيانات_نص_طبّق_ترانسفورم": "mleap.sklearn.preprocessing.data.StringMap.transform",
    "مليب_سكليرن_بريبروسيسينج_بيانات_نص_طبّق_ديسيرياليز_فروم_بوندل": "mleap.sklearn.preprocessing.data.StringMap.deserialize_from_bundle",
    "مليب_سكليرن_بريبروسيسينج_بيانات_نص_طبّق_سيرياليز_إلى_بوندل": "mleap.sklearn.preprocessing.data.StringMap.serialize_to_bundle",
    "مليب_سكليرن_بريبروسيسينج_بيانات_نص_طبّق_فيت": "mleap.sklearn.preprocessing.data.StringMap.fit",
    "مليب_سكليرن_بريبروسيسينج_بيانات_نص_طبّق_فيت_ترانسفورم": "mleap.sklearn.preprocessing.data.StringMap.fit_transform",
    "مليب_سكليرن_بريبروسيسينج_بيانات_واحد_هوت_ينكودير_سيرياليزير": "mleap.sklearn.preprocessing.data.OneHotEncoderSerializer",
    "مليب_سكليرن_بريبروسيسينج_بيانات_واحد_هوت_ينكودير_سيرياليزير_ديسيرياليز_فروم_بوندل": "mleap.sklearn.preprocessing.data.OneHotEncoderSerializer.deserialize_from_bundle",
    "مليب_سكليرن_بريبروسيسينج_بيانات_واحد_هوت_ينكودير_سيرياليزير_سيرياليز_إلى_بوندل": "mleap.sklearn.preprocessing.data.OneHotEncoderSerializer.serialize_to_bundle",
    "مليب_سكليرن_بريبروسيسينج_بيانات_يمبوتير_سيرياليزير": "mleap.sklearn.preprocessing.data.ImputerSerializer",
    "مليب_سكليرن_بريبروسيسينج_بيانات_يمبوتير_سيرياليزير_سيرياليز_إلى_بوندل": "mleap.sklearn.preprocessing.data.ImputerSerializer.serialize_to_bundle",
    "مليب_سكليرن_بيبيلين_اضمم_بيبيلين": "mleap.sklearn.pipeline.zip_pipeline",
    "مليب_سكليرن_بيبيلين_ديسيرياليز_فروم_بوندل": "mleap.sklearn.pipeline.deserialize_from_bundle",
    "مليب_سكليرن_بيبيلين_سيرياليز_إلى_بوندل": "mleap.sklearn.pipeline.serialize_to_bundle",
    "مليب_سكليرن_بيبيلين_سيمبل_سيرياليزير": "mleap.sklearn.pipeline.SimpleSerializer",
    "مليب_سكليرن_بيبيلين_سيمبل_سيرياليزير_جلب_بوندل": "mleap.sklearn.pipeline.SimpleSerializer.get_bundle",
    "مليب_سكليرن_بيبيلين_سيمبل_سيرياليزير_جلب_موديل": "mleap.sklearn.pipeline.SimpleSerializer.get_model",
    "مليب_سكليرن_بيبيلين_سيمبل_سيرياليزير_جلب_نود": "mleap.sklearn.pipeline.SimpleSerializer.get_node",
    "مليب_سكليرن_بيبيلين_سيمبل_سيرياليزير_ديسيرياليز_فروم_بوندل": "mleap.sklearn.pipeline.SimpleSerializer.deserialize_from_bundle",
    "مليب_سكليرن_بيبيلين_سيمبل_سيرياليزير_سيرياليز_إلى_بوندل": "mleap.sklearn.pipeline.SimpleSerializer.serialize_to_bundle",
    "مليب_سكليرن_بيبيلين_مليب_ينيت": "mleap.sklearn.pipeline.mleap_init",
    "مليب_سكليرن_تري_تري_سيرياليز_إلى_بوندل": "mleap.sklearn.tree.tree.serialize_to_bundle",
    "مليب_سكليرن_تري_تري_سيمبل_سيرياليزير": "mleap.sklearn.tree.tree.SimpleSerializer",
    "مليب_سكليرن_تري_تري_سيمبل_سيرياليزير_سيرياليز_إلى_بوندل": "mleap.sklearn.tree.tree.SimpleSerializer.serialize_to_bundle",
    "مليب_سكليرن_تري_تري_سيمبل_سيرياليزير_سيرياليز_تري": "mleap.sklearn.tree.tree.SimpleSerializer.serialize_tree",
    "مليب_سكليرن_تري_تري_مليب_ينيت": "mleap.sklearn.tree.tree.mleap_init",
    "مليب_سكليرن_ديكومبوسيتيون_بكا_سيرياليز_إلى_بوندل": "mleap.sklearn.decomposition.pca.serialize_to_bundle",
    "مليب_سكليرن_ديكومبوسيتيون_بكا_سيمبل_سبارك_سيرياليزير": "mleap.sklearn.decomposition.pca.SimpleSparkSerializer",
    "مليب_سكليرن_ديكومبوسيتيون_بكا_سيمبل_سبارك_سيرياليزير_سيرياليز_إلى_بوندل": "mleap.sklearn.decomposition.pca.SimpleSparkSerializer.serialize_to_bundle",
    "مليب_سكليرن_ديكومبوسيتيون_بكا_سيمبل_سبارك_سيرياليزير_ضبط_بريديكتيون_كولومن": "mleap.sklearn.decomposition.pca.SimpleSparkSerializer.set_prediction_column",
    "مليب_سكليرن_ديكومبوسيتيون_بكا_سيمبل_سبارك_سيرياليزير_ضبط_ينبوت_فيتوريس": "mleap.sklearn.decomposition.pca.SimpleSparkSerializer.set_input_features",
    "مليب_سكليرن_ديكومبوسيتيون_بكا_مليب_ينيت": "mleap.sklearn.decomposition.pca.mleap_init",
    "مليب_سكليرن_سفم_ديسيرياليز_فروم_بوندل": "mleap.sklearn.svm.deserialize_from_bundle",
    "مليب_سكليرن_سفم_سيرياليز_إلى_بوندل": "mleap.sklearn.svm.serialize_to_bundle",
    "مليب_سكليرن_سفم_سيمبل_سيرياليزير": "mleap.sklearn.svm.SimpleSerializer",
    "مليب_سكليرن_سفم_سيمبل_سيرياليزير_ديسيرياليز_فروم_بوندل": "mleap.sklearn.svm.SimpleSerializer.deserialize_from_bundle",
    "مليب_سكليرن_سفم_سيمبل_سيرياليزير_سيرياليز_إلى_بوندل": "mleap.sklearn.svm.SimpleSerializer.serialize_to_bundle",
    "مليب_سكليرن_سفم_سيمبل_سيرياليزير_ضبط_بريديكتيون_كولومن": "mleap.sklearn.svm.SimpleSerializer.set_prediction_column",
    "مليب_سكليرن_سفم_سيمبل_سيرياليزير_ضبط_ينبوت_فيتوريس": "mleap.sklearn.svm.SimpleSerializer.set_input_features",
    "مليب_سكليرن_سفم_مليب_ينيت": "mleap.sklearn.svm.mleap_init",
    "مليب_سكليرن_فيتور_اتحاد_ديسيرياليز_فروم_بوندل": "mleap.sklearn.feature_union.deserialize_from_bundle",
    "مليب_سكليرن_فيتور_اتحاد_سيرياليز_إلى_بوندل": "mleap.sklearn.feature_union.serialize_to_bundle",
    "مليب_سكليرن_فيتور_اتحاد_سيمبليك_سيرياليزير": "mleap.sklearn.feature_union.SimplekSerializer",
    "مليب_سكليرن_فيتور_اتحاد_سيمبليك_سيرياليزير_ديسيرياليز_فروم_بوندل": "mleap.sklearn.feature_union.SimplekSerializer.deserialize_from_bundle",
    "مليب_سكليرن_فيتور_اتحاد_سيمبليك_سيرياليزير_سيرياليز_إلى_بوندل": "mleap.sklearn.feature_union.SimplekSerializer.serialize_to_bundle",
    "مليب_سكليرن_فيتور_اتحاد_مليب_ينيت": "mleap.sklearn.feature_union.mleap_init",
    "مليب_سكليرن_فيتور_يكستراكتيون_نص_تفيدف_ستيب": "mleap.sklearn.feature_extraction.text.TfidfStep",
    "مليب_سكليرن_فيتور_يكستراكتيون_نص_تفيدف_ستيب_سيرياليز_إلى_بوندل": "mleap.sklearn.feature_extraction.text.TfidfStep.serialize_to_bundle",
    "مليب_سكليرن_فيتور_يكستراكتيون_نص_تفيدف_فيكتوريزير_سيرياليزير": "mleap.sklearn.feature_extraction.text.TfidfVectorizerSerializer",
    "مليب_سكليرن_فيتور_يكستراكتيون_نص_تفيدف_فيكتوريزير_سيرياليزير_سيرياليز_إلى_بوندل": "mleap.sklearn.feature_extraction.text.TfidfVectorizerSerializer.serialize_to_bundle",
    "مليب_سكليرن_فيتور_يكستراكتيون_نص_تفيدف_فيكتوريزير_سيرياليزير_ضبط_بريديكتيون_كولومن": "mleap.sklearn.feature_extraction.text.TfidfVectorizerSerializer.set_prediction_column",
    "مليب_سكليرن_فيتور_يكستراكتيون_نص_تفيدف_فيكتوريزير_سيرياليزير_ضبط_ينبوت_فيتوريس": "mleap.sklearn.feature_extraction.text.TfidfVectorizerSerializer.set_input_features",
    "مليب_سكليرن_فيتور_يكستراكتيون_نص_سيرياليز_إلى_بوندل": "mleap.sklearn.feature_extraction.text.serialize_to_bundle",
    "مليب_سكليرن_فيتور_يكستراكتيون_نص_سيمبل_سيرياليزير": "mleap.sklearn.feature_extraction.text.SimpleSerializer",
    "مليب_سكليرن_فيتور_يكستراكتيون_نص_سيمبل_سيرياليزير_سيرياليز_إلى_بوندل": "mleap.sklearn.feature_extraction.text.SimpleSerializer.serialize_to_bundle",
    "مليب_سكليرن_فيتور_يكستراكتيون_نص_سيمبل_سيرياليزير_ضبط_بريديكتيون_كولومن": "mleap.sklearn.feature_extraction.text.SimpleSerializer.set_prediction_column",
    "مليب_سكليرن_فيتور_يكستراكتيون_نص_سيمبل_سيرياليزير_ضبط_ينبوت_فيتوريس": "mleap.sklearn.feature_extraction.text.SimpleSerializer.set_input_features",
    "مليب_سكليرن_فيتور_يكستراكتيون_نص_عدد_فيكتوريزير_سيرياليزير": "mleap.sklearn.feature_extraction.text.CountVectorizerSerializer",
    "مليب_سكليرن_فيتور_يكستراكتيون_نص_عدد_فيكتوريزير_سيرياليزير_سيرياليز_إلى_بوندل": "mleap.sklearn.feature_extraction.text.CountVectorizerSerializer.serialize_to_bundle",
    "مليب_سكليرن_فيتور_يكستراكتيون_نص_مليب_ينيت": "mleap.sklearn.feature_extraction.text.mleap_init",
    "مليب_سكليرن_لوجيستيك_ديسيرياليز_فروم_بوندل": "mleap.sklearn.logistic.deserialize_from_bundle",
    "مليب_سكليرن_لوجيستيك_سيرياليز_إلى_بوندل": "mleap.sklearn.logistic.serialize_to_bundle",
    "مليب_سكليرن_لوجيستيك_سيمبل_سيرياليزير": "mleap.sklearn.logistic.SimpleSerializer",
    "مليب_سكليرن_لوجيستيك_سيمبل_سيرياليزير_ديسيرياليز_فروم_بوندل": "mleap.sklearn.logistic.SimpleSerializer.deserialize_from_bundle",
    "مليب_سكليرن_لوجيستيك_سيمبل_سيرياليزير_سيرياليز_إلى_بوندل": "mleap.sklearn.logistic.SimpleSerializer.serialize_to_bundle",
    "مليب_سكليرن_لوجيستيك_سيمبل_سيرياليزير_ضبط_بريديكتيون_كولومن": "mleap.sklearn.logistic.SimpleSerializer.set_prediction_column",
    "مليب_سكليرن_لوجيستيك_سيمبل_سيرياليزير_ضبط_ينبوت_فيتوريس": "mleap.sklearn.logistic.SimpleSerializer.set_input_features",
    "مليب_سكليرن_لوجيستيك_مليب_ينيت": "mleap.sklearn.logistic.mleap_init",
    "مليب_سكليرن_يكستينسيونس_بيانات_ديفين_يستيماتور": "mleap.sklearn.extensions.data.DefineEstimator",
    "مليب_سكليرن_يكستينسيونس_بيانات_ديفين_يستيماتور_بريديكت": "mleap.sklearn.extensions.data.DefineEstimator.predict",
    "مليب_سكليرن_يكستينسيونس_بيانات_ديفين_يستيماتور_ترانسفورم": "mleap.sklearn.extensions.data.DefineEstimator.transform",
    "مليب_سكليرن_يكستينسيونس_بيانات_ديفين_يستيماتور_ضبط_فيت_ريكويست": "mleap.sklearn.extensions.data.DefineEstimator.set_fit_request",
    "مليب_سكليرن_يكستينسيونس_بيانات_ديفين_يستيماتور_فيت": "mleap.sklearn.extensions.data.DefineEstimator.fit",
    "مليب_سكليرن_يكستينسيونس_بيانات_ديفين_يستيماتور_فيت_ترانسفورم": "mleap.sklearn.extensions.data.DefineEstimator.fit_transform",
    "مليب_سكليرن_يكستينسيونس_بيانات_يمبوتير": "mleap.sklearn.extensions.data.Imputer",
    "مليب_سكليرن_يكستينسيونس_بيانات_يمبوتير_ترانسفورم": "mleap.sklearn.extensions.data.Imputer.transform",
    "مليب_سكليرن_يكستينسيونس_بيانات_يمبوتير_سيرياليز_إلى_بوندل": "mleap.sklearn.extensions.data.Imputer.serialize_to_bundle",
    "مليب_سكليرن_يكستينسيونس_بيانات_يمبوتير_فيت": "mleap.sklearn.extensions.data.Imputer.fit",
    "مليب_سكليرن_ينسيمبل_فوريست_سيرياليز_إلى_بوندل": "mleap.sklearn.ensemble.forest.serialize_to_bundle",
    "مليب_سكليرن_ينسيمبل_فوريست_سيمبل_سيرياليزير": "mleap.sklearn.ensemble.forest.SimpleSerializer",
    "مليب_سكليرن_ينسيمبل_فوريست_سيمبل_سيرياليزير_سيرياليز_إلى_بوندل": "mleap.sklearn.ensemble.forest.SimpleSerializer.serialize_to_bundle",
    "مليب_سكليرن_ينسيمبل_فوريست_مليب_ينيت": "mleap.sklearn.ensemble.forest.mleap_init",
}

MLEAP_CONSTS = {
}

IMPORT_MODULES = ['mleap', 'mleap.bundle.serialize', 'mleap.pyspark.feature.math_binary', 'mleap.pyspark.feature.math_unary', 'mleap.pyspark.feature.string_map', 'mleap.pyspark.py2scala', 'mleap.pyspark.spark_support', 'mleap.sklearn.base', 'mleap.sklearn.decomposition.pca', 'mleap.sklearn.ensemble.forest', 'mleap.sklearn.extensions.data', 'mleap.sklearn.feature_extraction.text', 'mleap.sklearn.feature_union', 'mleap.sklearn.logistic', 'mleap.sklearn.pipeline', 'mleap.sklearn.preprocessing.data', 'mleap.sklearn.svm', 'mleap.sklearn.tree.tree']
IMPORT_CHECK = r"(?<![\w.])(?:mleap)\."
IMPORT_STATEMENT = "import " + ", ".join(IMPORT_MODULES)

MLEAP_HELP = [
    "# mleap - مكتبة mleap للغة APL",
]

_MLEAP_TOKEN = re.compile(
    r"(?P<dot>\.)?"
    r"(?P<word>(?!\d)[\w\u064B-\u065F\u0670]+)"
    r"(?P<open>\s*\()?"
)

USER_NAMES = set()


def _mleap_replace(match):
    dot = match.group("dot")
    word = match.group("word")
    open_paren = match.group("open")
    if word in USER_NAMES:
        return match.group(0)
    if dot:
        return match.group(0)
    if word in MLEAP_CONSTS:
        return MLEAP_CONSTS[word]
    if word in MLEAP_FUNCS:
        return MLEAP_FUNCS[word] + (open_paren or "")
    return match.group(0)


def MLEAP_SUBSTITUTE(text):
    """يترجم كلمات المكتبة في نص واحد ويُرجع المترجم."""
    if not text:
        return text
    return _MLEAP_TOKEN.sub(_mleap_replace, text)
