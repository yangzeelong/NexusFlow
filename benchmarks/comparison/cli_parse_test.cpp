// CLI-validation probe for the comparison harness. It parses arguments only;
// it never constructs or runs a pipeline. CTest uses it to check that invalid
// payload names and conflicting pacing flags fail before a CSV row is written.

#include "common.hpp"

int main(int argc, char** argv)
{
    const cmp::Options opt = cmp::ParseOptions(argc, argv);
    (void)opt;
    return 0;
}
