/************************************************************************
Copyright 2017-present eBay Inc.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    https://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
**************************************************************************/

#pragma once

#include <string>

namespace jungle {

class PackedBtreeStatus {
public:
    enum Value {
        OK                      =  0,
        INVALID_PARAMETERS      = -1,
        KEY_NOT_FOUND           = -2,
        KEY_ALREADY_EXISTS      = -3,
        INVALID_MAGIC           = -4,
        CHECKSUM_ERROR          = -5,
        UNSUPPORTED_VERSION     = -6,
        CORRUPTED_NODE          = -7,
        NODE_SIZE_EXCEEDED      = -8,
        FILE_IO_ERROR           = -9,
        NOT_OPENED              = -10,
        ALREADY_OPENED          = -11,
        MARKER_NOT_FOUND        = -12,
        CORRUPTED_MARKER        = -13,
        INVALID_SEQNUM          = -14,
        OUT_OF_RANGE            = -15,
        NOT_INITIALIZED         = -16,
        NO_SEQ_TREE             = -17,
        ALREADY_COMMITTED       = -18,

        ERROR                   = -32768
    };

    PackedBtreeStatus() : val(OK) {}
    PackedBtreeStatus(int _val) : val((Value)_val) {}
    PackedBtreeStatus(Value _val) : val(_val) {}

    explicit operator bool() const { return ok(); }
    inline bool operator==(const PackedBtreeStatus::Value _val) const {
        return val == _val;
    }
    operator int() const { return (int)val; }
    Value getValue() const { return val; }
    bool ok() const { return val == OK; }

    std::string toString() const {
        switch (val) {
        case OK:                    return "OK";
        case INVALID_PARAMETERS:    return "INVALID_PARAMETERS";
        case KEY_NOT_FOUND:         return "KEY_NOT_FOUND";
        case KEY_ALREADY_EXISTS:    return "KEY_ALREADY_EXISTS";
        case INVALID_MAGIC:         return "INVALID_MAGIC";
        case CHECKSUM_ERROR:        return "CHECKSUM_ERROR";
        case UNSUPPORTED_VERSION:   return "UNSUPPORTED_VERSION";
        case CORRUPTED_NODE:        return "CORRUPTED_NODE";
        case NODE_SIZE_EXCEEDED:    return "NODE_SIZE_EXCEEDED";
        case FILE_IO_ERROR:         return "FILE_IO_ERROR";
        case NOT_OPENED:            return "NOT_OPENED";
        case ALREADY_OPENED:        return "ALREADY_OPENED";
        case MARKER_NOT_FOUND:      return "MARKER_NOT_FOUND";
        case CORRUPTED_MARKER:      return "CORRUPTED_MARKER";
        case INVALID_SEQNUM:        return "INVALID_SEQNUM";
        case OUT_OF_RANGE:          return "OUT_OF_RANGE";
        case NOT_INITIALIZED:       return "NOT_INITIALIZED";
        case NO_SEQ_TREE:           return "NO_SEQ_TREE";
        case ALREADY_COMMITTED:     return "ALREADY_COMMITTED";
        case ERROR:                 return "ERROR";
        default:                    return "UNKNOWN";
        }
    }

private:
    Value val;
};

} // namespace jungle
