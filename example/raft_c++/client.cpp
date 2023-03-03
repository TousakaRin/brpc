// test raft example



#include <gflags/gflags.h>
#include <butil/logging.h>
#include "raft.pb.h"

int main(int argc, char** argv) {
    // Parse gflags. We recommend you to use gflags as well.
    GFLAGS_NS::ParseCommandLineFlags(&argc, &argv, true);
    
    LOG(ERROR) << "Hello";
    return 0;
}
