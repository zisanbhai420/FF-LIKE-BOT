# -*- coding: utf-8 -*-
# like_count_pb2.py — generated for like_count.proto
# Powered by XENON
"""Generated protocol buffer code."""
from google.protobuf import descriptor_pb2 as _descriptor_pb2
from google.protobuf import descriptor_pool as _descriptor_pool
from google.protobuf import symbol_database as _symbol_database
from google.protobuf.internal import builder as _builder

_sym_db = _symbol_database.Default()

_fdp = _descriptor_pb2.FileDescriptorProto()
_fdp.name = "like_count.proto"
_fdp.package = ""
_fdp.syntax = "proto3"

_info = _fdp.message_type.add()
_info.name = "Info"

f_acc = _info.field.add()
f_acc.name = "AccountInfo"
f_acc.number = 1
f_acc.label = 1
f_acc.type = 11  # TYPE_MESSAGE
f_acc.type_name = ".Info.BasicInfo"

_basic = _info.nested_type.add()
_basic.name = "BasicInfo"

def _add_field(msg, name, num, ftype):
    fd = msg.field.add()
    fd.name = name
    fd.number = num
    fd.label = 1
    fd.type = ftype
    return fd

_add_field(_basic, "UID", 1, 3)               # int64
_add_field(_basic, "PlayerNickname", 3, 9)    # string
_add_field(_basic, "Region", 5, 9)            # string
_add_field(_basic, "Level", 6, 5)             # int32
_add_field(_basic, "Exp", 7, 5)               # int32
_add_field(_basic, "Likes", 21, 3)            # int64

DESCRIPTOR = _descriptor_pool.Default().AddSerializedFile(_fdp.SerializeToString())
_globals = globals()
_builder.BuildMessageAndEnumDescriptors(DESCRIPTOR, _globals)
_builder.BuildTopDescriptorsAndMessages(DESCRIPTOR, "like_count_pb2", _globals)
