---
title: Redundancy
---

Vandermonde Matrix (Most common in storage): Yes, they remain the exact same. In a standard systematic Vandermonde setup, parity chunk \(P_{0}\) is always calculated using row 0, and \(P_{1}\) is always calculated using row 1. Adding \(P_2, P_3,\) and \(P_{4}\) just means calculating three new rows from the original 5 data chunks without altering \(P_{0}\) or \(P_{1}\). (Note: You must ensure the resulting \(10 \times 5\) matrix remains invertible for all combinations, which standard Vandermonde doesn't always guarantee without careful construction).

Cauchy Matrix: Usually no, the redundancy chunks change if more chunks are added. Cauchy matrices depend on the total size of the matrix (\(N\) and \(K\)) to define the field elements (\(x_i + y_j\)). Changing the total chunk count from 7 to 10 changes the generator matrix coefficients, meaning \(P_{0}\) and \(P_{1}\) will have different values.

By default, `klauspost/reedsolomon` uses a systematic Vandermonde matrix over GF(2⁸) (specifically matching Backblaze's open-source JavaReedSolomon implementation). Backblaze Vandermonde (Default): Starts with a full (K + M) × K Vandermonde matrix where element (i, j) is \(i^{j}\). It then multiplies the entire matrix by the inverse of the top K × K submatrix. This forces the top K rows into an identity matrix while transforming the bottom M rows so that every K × K submatrix is guaranteed to be invertible (Maximum Distance Separable).
