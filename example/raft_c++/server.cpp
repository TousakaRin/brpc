// test raft example

#include <sys/types.h>
#include <sys/stat.h>
#include <fcntl.h>

#include <gflags/gflags.h>
#include <google/protobuf/io/zero_copy_stream_impl.h>
#include <google/protobuf/io/zero_copy_stream.h>
#include <butil/logging.h>
#include <brpc/server.h>
#include <butil/file_util.h>
#include <brpc/traceprintf.h>
#include "raft.pb.h"

#include "raft_service.h"

DEFINE_int32(port, 8000, "TCP Port of this server");

int main(int argc, char** argv) {
    // Parse gflags. We recommend you to use gflags as well.
    GFLAGS_NS::ParseCommandLineFlags(&argc, &argv, true);

    raft::RaftServiceImpl service;
    LOG(ERROR) << "Hello";
    return 0;
}
