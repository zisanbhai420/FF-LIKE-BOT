# -*- coding: utf-8 -*-
# uid_generator_pb2.py — generated for uid_generator.proto
# Powered by XENON
"""Generated protocol buffer code."""
from google.protobuf import descriptor_pb2 as _descriptor_pb2
from google.protobuf import descriptor_pool as _descriptor_pool
from google.protobuf import symbol_database as _symbol_database
from google.protobuf.internal import builder as _builder

_sym_db = _symbol_database.Default()

_fdp = _descriptor_pb2.FileDescriptorProto()
_fdp.name = "uid_generator.proto"
_fdp.package = ""
_fdp.syntax = "proto3"

_msg = _fdp.message_type.add()
_msg.name = "uid_generator"

f1 = _msg.field.add()
f1.name = "krishna_"
f1.number = 1
f1.label = 1
f1.type = 3  # TYPE_INT64

f2 = _msg.field.add()
f2.name = "teamXdarks"
f2.number = 2
f2.label = 1
f2.type = 3  # TYPE_INT64

DESCRIPTOR = _descriptor_pool.Default().AddSerializedFile(_fdp.SerializeToString())
_globals = globals()
_builder.BuildMessageAndEnumDescriptors(DESCRIPTOR, _globals)
_builder.BuildTopDescriptorsAndMessages(DESCRIPTOR, "uid_generator_pb2", _globals)
