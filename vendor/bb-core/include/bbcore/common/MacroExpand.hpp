#pragma once

// Variadic macro expansion: BB_PASTE(f, a, b, c) expands to f(a) f(b) f(c).
// Supports up to 32 arguments.

#define BB_GET_MACRO(_1, _2, _3, _4, _5, _6, _7, _8, _9, _10, _11, _12, _13, _14, _15, _16, _17, \
                     _18, _19, _20, _21, _22, _23, _24, _25, _26, _27, _28, _29, _30, _31, _32, \
                     M, ...) M

#define BB_PASTE(f, ...)                                                                          \
    BB_GET_MACRO(__VA_ARGS__, BB_P32, BB_P31, BB_P30, BB_P29, BB_P28, BB_P27, BB_P26, BB_P25,     \
                 BB_P24, BB_P23, BB_P22, BB_P21, BB_P20, BB_P19, BB_P18, BB_P17, BB_P16, BB_P15,  \
                 BB_P14, BB_P13, BB_P12, BB_P11, BB_P10, BB_P9, BB_P8, BB_P7, BB_P6, BB_P5,       \
                 BB_P4, BB_P3, BB_P2, BB_P1)(f, __VA_ARGS__)

#define BB_P1(f, v0) f(v0)
#define BB_P2(f, v0, v1) BB_P1(f, v0) BB_P1(f, v1)
#define BB_P3(f, v0, v1, v2) BB_P1(f, v0) BB_P2(f, v1, v2)
#define BB_P4(f, v0, v1, v2, v3) BB_P1(f, v0) BB_P3(f, v1, v2, v3)
#define BB_P5(f, v0, v1, v2, v3, v4) BB_P1(f, v0) BB_P4(f, v1, v2, v3, v4)
#define BB_P6(f, v0, v1, v2, v3, v4, v5) BB_P1(f, v0) BB_P5(f, v1, v2, v3, v4, v5)
#define BB_P7(f, v0, v1, v2, v3, v4, v5, v6) BB_P1(f, v0) BB_P6(f, v1, v2, v3, v4, v5, v6)
#define BB_P8(f, v0, v1, v2, v3, v4, v5, v6, v7) BB_P1(f, v0) BB_P7(f, v1, v2, v3, v4, v5, v6, v7)
#define BB_P9(f, v0, v1, v2, v3, v4, v5, v6, v7, v8) \
    BB_P1(f, v0) BB_P8(f, v1, v2, v3, v4, v5, v6, v7, v8)
#define BB_P10(f, v0, v1, v2, v3, v4, v5, v6, v7, v8, v9) \
    BB_P1(f, v0) BB_P9(f, v1, v2, v3, v4, v5, v6, v7, v8, v9)
#define BB_P11(f, v0, v1, v2, v3, v4, v5, v6, v7, v8, v9, v10) \
    BB_P1(f, v0) BB_P10(f, v1, v2, v3, v4, v5, v6, v7, v8, v9, v10)
#define BB_P12(f, v0, v1, v2, v3, v4, v5, v6, v7, v8, v9, v10, v11) \
    BB_P1(f, v0) BB_P11(f, v1, v2, v3, v4, v5, v6, v7, v8, v9, v10, v11)
#define BB_P13(f, v0, v1, v2, v3, v4, v5, v6, v7, v8, v9, v10, v11, v12) \
    BB_P1(f, v0) BB_P12(f, v1, v2, v3, v4, v5, v6, v7, v8, v9, v10, v11, v12)
#define BB_P14(f, v0, v1, v2, v3, v4, v5, v6, v7, v8, v9, v10, v11, v12, v13) \
    BB_P1(f, v0) BB_P13(f, v1, v2, v3, v4, v5, v6, v7, v8, v9, v10, v11, v12, v13)
#define BB_P15(f, v0, v1, v2, v3, v4, v5, v6, v7, v8, v9, v10, v11, v12, v13, v14) \
    BB_P1(f, v0) BB_P14(f, v1, v2, v3, v4, v5, v6, v7, v8, v9, v10, v11, v12, v13, v14)
#define BB_P16(f, v0, v1, v2, v3, v4, v5, v6, v7, v8, v9, v10, v11, v12, v13, v14, v15) \
    BB_P1(f, v0) BB_P15(f, v1, v2, v3, v4, v5, v6, v7, v8, v9, v10, v11, v12, v13, v14, v15)
#define BB_P17(f, v0, v1, v2, v3, v4, v5, v6, v7, v8, v9, v10, v11, v12, v13, v14, v15, v16) \
    BB_P1(f, v0) BB_P16(f, v1, v2, v3, v4, v5, v6, v7, v8, v9, v10, v11, v12, v13, v14, v15, v16)
#define BB_P18(f, v0, v1, v2, v3, v4, v5, v6, v7, v8, v9, v10, v11, v12, v13, v14, v15, v16, v17) \
    BB_P1(f, v0) BB_P17(f, v1, v2, v3, v4, v5, v6, v7, v8, v9, v10, v11, v12, v13, v14, v15, v16, \
                        v17)
#define BB_P19(f, v0, v1, v2, v3, v4, v5, v6, v7, v8, v9, v10, v11, v12, v13, v14, v15, v16, v17, \
               v18)                                                                               \
    BB_P1(f, v0) BB_P18(f, v1, v2, v3, v4, v5, v6, v7, v8, v9, v10, v11, v12, v13, v14, v15, v16, \
                        v17, v18)
#define BB_P20(f, v0, v1, v2, v3, v4, v5, v6, v7, v8, v9, v10, v11, v12, v13, v14, v15, v16, v17, \
               v18, v19)                                                                          \
    BB_P1(f, v0) BB_P19(f, v1, v2, v3, v4, v5, v6, v7, v8, v9, v10, v11, v12, v13, v14, v15, v16, \
                        v17, v18, v19)
#define BB_P21(f, v0, v1, v2, v3, v4, v5, v6, v7, v8, v9, v10, v11, v12, v13, v14, v15, v16, v17, \
               v18, v19, v20)                                                                     \
    BB_P1(f, v0) BB_P20(f, v1, v2, v3, v4, v5, v6, v7, v8, v9, v10, v11, v12, v13, v14, v15, v16, \
                        v17, v18, v19, v20)
#define BB_P22(f, v0, v1, v2, v3, v4, v5, v6, v7, v8, v9, v10, v11, v12, v13, v14, v15, v16, v17, \
               v18, v19, v20, v21)                                                                \
    BB_P1(f, v0) BB_P21(f, v1, v2, v3, v4, v5, v6, v7, v8, v9, v10, v11, v12, v13, v14, v15, v16, \
                        v17, v18, v19, v20, v21)
#define BB_P23(f, v0, v1, v2, v3, v4, v5, v6, v7, v8, v9, v10, v11, v12, v13, v14, v15, v16, v17, \
               v18, v19, v20, v21, v22)                                                           \
    BB_P1(f, v0) BB_P22(f, v1, v2, v3, v4, v5, v6, v7, v8, v9, v10, v11, v12, v13, v14, v15, v16, \
                        v17, v18, v19, v20, v21, v22)
#define BB_P24(f, v0, v1, v2, v3, v4, v5, v6, v7, v8, v9, v10, v11, v12, v13, v14, v15, v16, v17, \
               v18, v19, v20, v21, v22, v23)                                                      \
    BB_P1(f, v0) BB_P23(f, v1, v2, v3, v4, v5, v6, v7, v8, v9, v10, v11, v12, v13, v14, v15, v16, \
                        v17, v18, v19, v20, v21, v22, v23)
#define BB_P25(f, v0, v1, v2, v3, v4, v5, v6, v7, v8, v9, v10, v11, v12, v13, v14, v15, v16, v17, \
               v18, v19, v20, v21, v22, v23, v24)                                                 \
    BB_P1(f, v0) BB_P24(f, v1, v2, v3, v4, v5, v6, v7, v8, v9, v10, v11, v12, v13, v14, v15, v16, \
                        v17, v18, v19, v20, v21, v22, v23, v24)
#define BB_P26(f, v0, v1, v2, v3, v4, v5, v6, v7, v8, v9, v10, v11, v12, v13, v14, v15, v16, v17, \
               v18, v19, v20, v21, v22, v23, v24, v25)                                            \
    BB_P1(f, v0) BB_P25(f, v1, v2, v3, v4, v5, v6, v7, v8, v9, v10, v11, v12, v13, v14, v15, v16, \
                        v17, v18, v19, v20, v21, v22, v23, v24, v25)
#define BB_P27(f, v0, v1, v2, v3, v4, v5, v6, v7, v8, v9, v10, v11, v12, v13, v14, v15, v16, v17, \
               v18, v19, v20, v21, v22, v23, v24, v25, v26)                                       \
    BB_P1(f, v0) BB_P26(f, v1, v2, v3, v4, v5, v6, v7, v8, v9, v10, v11, v12, v13, v14, v15, v16, \
                        v17, v18, v19, v20, v21, v22, v23, v24, v25, v26)
#define BB_P28(f, v0, v1, v2, v3, v4, v5, v6, v7, v8, v9, v10, v11, v12, v13, v14, v15, v16, v17, \
               v18, v19, v20, v21, v22, v23, v24, v25, v26, v27)                                  \
    BB_P1(f, v0) BB_P27(f, v1, v2, v3, v4, v5, v6, v7, v8, v9, v10, v11, v12, v13, v14, v15, v16, \
                        v17, v18, v19, v20, v21, v22, v23, v24, v25, v26, v27)
#define BB_P29(f, v0, v1, v2, v3, v4, v5, v6, v7, v8, v9, v10, v11, v12, v13, v14, v15, v16, v17, \
               v18, v19, v20, v21, v22, v23, v24, v25, v26, v27, v28)                             \
    BB_P1(f, v0) BB_P28(f, v1, v2, v3, v4, v5, v6, v7, v8, v9, v10, v11, v12, v13, v14, v15, v16, \
                        v17, v18, v19, v20, v21, v22, v23, v24, v25, v26, v27, v28)
#define BB_P30(f, v0, v1, v2, v3, v4, v5, v6, v7, v8, v9, v10, v11, v12, v13, v14, v15, v16, v17, \
               v18, v19, v20, v21, v22, v23, v24, v25, v26, v27, v28, v29)                        \
    BB_P1(f, v0) BB_P29(f, v1, v2, v3, v4, v5, v6, v7, v8, v9, v10, v11, v12, v13, v14, v15, v16, \
                        v17, v18, v19, v20, v21, v22, v23, v24, v25, v26, v27, v28, v29)
#define BB_P31(f, v0, v1, v2, v3, v4, v5, v6, v7, v8, v9, v10, v11, v12, v13, v14, v15, v16, v17, \
               v18, v19, v20, v21, v22, v23, v24, v25, v26, v27, v28, v29, v30)                   \
    BB_P1(f, v0) BB_P30(f, v1, v2, v3, v4, v5, v6, v7, v8, v9, v10, v11, v12, v13, v14, v15, v16, \
                        v17, v18, v19, v20, v21, v22, v23, v24, v25, v26, v27, v28, v29, v30)
#define BB_P32(f, v0, v1, v2, v3, v4, v5, v6, v7, v8, v9, v10, v11, v12, v13, v14, v15, v16, v17, \
               v18, v19, v20, v21, v22, v23, v24, v25, v26, v27, v28, v29, v30, v31)              \
    BB_P1(f, v0) BB_P31(f, v1, v2, v3, v4, v5, v6, v7, v8, v9, v10, v11, v12, v13, v14, v15, v16, \
                        v17, v18, v19, v20, v21, v22, v23, v24, v25, v26, v27, v28, v29, v30, v31)
