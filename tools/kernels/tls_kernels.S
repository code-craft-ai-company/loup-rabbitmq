# This Source Code Form is subject to the terms of the Mozilla Public License, v. 2.0. If a copy of the MPL was
# not distributed with this file, You can obtain one at https://mozilla.org/MPL/2.0/.
#
# What TLS needs of the processor (x86-64) and Loup has no words for: AES-GCM with the processor's own instructions, and
# arithmetic modulo a large odd number. tools/gen_tls_kernels.py makes source/loup_tls/tls_kernels.loup from this file,
# as bytes, because Loup's assembler does not know the instructions for AES.
#
# Each part starts at a label `k_<name>:` and ends at the next one. It is run in the place where it stands, not called: it
# falls out at its end. It may use the registers rax, rcx, rdx, rsi, rdi, r8 to r11 and xmm0 to xmm15; it saves others, on a
# stack that was moved out of the way before. No branch and no address depends on a secret.

.intel_syntax noprefix
.text

# ---- AES-GCM ----
# The context: 0 the number of rounds, 16 the round keys (15 of 16 bytes), 256 the powers 1 to 4 of the hash key.

.macro reduce_ lo, hi, t, poly          # hi += lo * x^-128
    movdqa \t, \lo
    pclmulqdq \t, \poly, 0x10
    pshufd \lo, \lo, 78
    pxor \lo, \t
    movdqa \t, \lo
    pclmulqdq \t, \poly, 0x10
    pshufd \lo, \lo, 78
    pxor \lo, \t
    pxor \hi, \lo
.endm

.macro times_ a, h, lo, hi, mid, t       # (lo, mid, hi) += a * h; a is lost
    movdqa \t, \a
    pclmulqdq \t, \h, 0x00
    pxor \lo, \t
    movdqa \t, \a
    pclmulqdq \t, \h, 0x11
    pxor \hi, \t
    movdqa \t, \a
    pclmulqdq \t, \h, 0x10
    pxor \mid, \t
    pclmulqdq \a, \h, 0x01
    pxor \mid, \a
.endm

.macro join_ lo, hi, mid, t
    movdqa \t, \mid
    pslldq \t, 8
    psrldq \mid, 8
    pxor \lo, \t
    pxor \hi, \mid
.endm

# rdi context (its round count is there), rsi key
k_aes_prepare:
    mov rax, [rdi]
    movdqu xmm1, [rsi]
    movdqu [rdi + 16], xmm1
    lea rdx, [rdi + 32]
    cmp rax, 14
    je 20f
    .macro step128 rc
    aeskeygenassist xmm2, xmm1, \rc
    pshufd xmm2, xmm2, 0xff
    movdqa xmm3, xmm1
    pslldq xmm3, 4
    pxor xmm1, xmm3
    pslldq xmm3, 4
    pxor xmm1, xmm3
    pslldq xmm3, 4
    pxor xmm1, xmm3
    pxor xmm1, xmm2
    movdqu [rdx], xmm1
    add rdx, 16
    .endm
    step128 1
    step128 2
    step128 4
    step128 8
    step128 16
    step128 32
    step128 64
    step128 128
    step128 27
    step128 54
    jmp 30f
20:
    movdqu xmm4, [rsi + 16]
    movdqu [rdx], xmm4
    add rdx, 16
    .macro half_ a, b, rc, shuffle
    aeskeygenassist xmm2, \b, \rc
    pshufd xmm2, xmm2, \shuffle
    movdqa xmm3, \a
    pslldq xmm3, 4
    pxor \a, xmm3
    pslldq xmm3, 4
    pxor \a, xmm3
    pslldq xmm3, 4
    pxor \a, xmm3
    pxor \a, xmm2
    movdqu [rdx], \a
    add rdx, 16
    .endm
    half_ xmm1, xmm4, 1, 0xff
    half_ xmm4, xmm1, 0, 0xaa
    half_ xmm1, xmm4, 2, 0xff
    half_ xmm4, xmm1, 0, 0xaa
    half_ xmm1, xmm4, 4, 0xff
    half_ xmm4, xmm1, 0, 0xaa
    half_ xmm1, xmm4, 8, 0xff
    half_ xmm4, xmm1, 0, 0xaa
    half_ xmm1, xmm4, 16, 0xff
    half_ xmm4, xmm1, 0, 0xaa
    half_ xmm1, xmm4, 32, 0xff
    half_ xmm4, xmm1, 0, 0xaa
    half_ xmm1, xmm4, 64, 0xff
30:
    # the hash key: the cipher of zeros, its bytes reversed, times x
    pxor xmm0, xmm0
    lea rdx, [rdi + 16]
    movdqu xmm1, [rdx]
    pxor xmm0, xmm1
    mov rcx, rax
31: add rdx, 16
    movdqu xmm1, [rdx]
    sub rcx, 1
    jz 32f
    aesenc xmm0, xmm1
    jmp 31b
32: aesenclast xmm0, xmm1
    movdqu xmm15, [rip + 90f]
    movdqu xmm14, [rip + 91f]
    pshufb xmm0, xmm15
    movdqa xmm1, xmm0
    movdqa xmm2, xmm0
    psllq xmm0, 1
    psrlq xmm1, 63
    pslldq xmm1, 8
    por xmm0, xmm1
    pshufd xmm2, xmm2, 0xff
    psrad xmm2, 31
    pand xmm2, xmm14
    pxor xmm0, xmm2
    movdqu [rdi + 256], xmm0
    movdqa xmm5, xmm0
    lea rdx, [rdi + 272]
    mov ecx, 3
33: movdqa xmm1, xmm5
    pxor xmm2, xmm2
    pxor xmm3, xmm3
    pxor xmm4, xmm4
    times_ xmm1, xmm0, xmm2, xmm3, xmm4, xmm6
    join_ xmm2, xmm3, xmm4, xmm6
    reduce_ xmm2, xmm3, xmm6, xmm14
    movdqa xmm5, xmm3
    movdqu [rdx], xmm5
    add rdx, 16
    sub ecx, 1
    jnz 33b
    jmp 99f
90: .byte 15,14,13,12,11,10,9,8,7,6,5,4,3,2,1,0
91: .quad 1, 0xc200000000000000
99:

# rdi context, rsi from, rdx to (the same place, or before it), rcx how many bytes, r9 1 to encrypt or 0 to decrypt,
# r8 a block of its own: 0 the 12 bytes of the nonce and 4 for the counter, 16 the further data, padded to 16 bytes, 32 the
# tag comes here, 48 how long the further data is, 64 room for 16 bytes, 80 room for 16.
# xmm15 the order of bytes, xmm14 the polynomial, xmm13 the counter, xmm12 the hash, xmm11 one
k_gcm:
    movdqu xmm15, [rip + 90f]
    movdqu xmm14, [rip + 91f]
    movdqu xmm11, [rip + 92f]
    mov dword ptr [r8 + 12], 0x01000000
    movdqu xmm13, [r8]
    pshufb xmm13, xmm15
    # the mask of the tag
    movdqu xmm0, [r8]
    call 80f
    movdqu [r8 + 80], xmm0
    mov r11, rcx
    pxor xmm12, xmm12
    cmp qword ptr [r8 + 48], 0
    je 10f
    movdqu xmm0, [r8 + 16]
    pshufb xmm0, xmm15
    pxor xmm12, xmm0
    call 70f
10: cmp rcx, 64
    jb 40f
    # four blocks at once
    paddd xmm13, xmm11
    movdqa xmm0, xmm13
    pshufb xmm0, xmm15
    paddd xmm13, xmm11
    movdqa xmm1, xmm13
    pshufb xmm1, xmm15
    paddd xmm13, xmm11
    movdqa xmm2, xmm13
    pshufb xmm2, xmm15
    paddd xmm13, xmm11
    movdqa xmm3, xmm13
    pshufb xmm3, xmm15
    mov rax, [rdi]
    lea r10, [rdi + 16]
    movdqu xmm4, [r10]
    pxor xmm0, xmm4
    pxor xmm1, xmm4
    pxor xmm2, xmm4
    pxor xmm3, xmm4
11: add r10, 16
    movdqu xmm4, [r10]
    sub rax, 1
    jz 12f
    aesenc xmm0, xmm4
    aesenc xmm1, xmm4
    aesenc xmm2, xmm4
    aesenc xmm3, xmm4
    jmp 11b
12: aesenclast xmm0, xmm4
    aesenclast xmm1, xmm4
    aesenclast xmm2, xmm4
    aesenclast xmm3, xmm4
    movdqu xmm5, [rsi]
    movdqu xmm6, [rsi + 16]
    movdqu xmm7, [rsi + 32]
    movdqu xmm8, [rsi + 48]
    pxor xmm0, xmm5
    pxor xmm1, xmm6
    pxor xmm2, xmm7
    pxor xmm3, xmm8
    movdqu [rdx], xmm0
    movdqu [rdx + 16], xmm1
    movdqu [rdx + 32], xmm2
    movdqu [rdx + 48], xmm3
    test r9, r9
    jz 13f
    movdqa xmm5, xmm0
    movdqa xmm6, xmm1
    movdqa xmm7, xmm2
    movdqa xmm8, xmm3
13: # the hash of the four blocks of the cipher's text in xmm5 to xmm8
    pshufb xmm5, xmm15
    pshufb xmm6, xmm15
    pshufb xmm7, xmm15
    pshufb xmm8, xmm15
    pxor xmm5, xmm12
    pxor xmm0, xmm0
    pxor xmm1, xmm1
    pxor xmm2, xmm2
    movdqu xmm3, [rdi + 304]
    times_ xmm5, xmm3, xmm0, xmm1, xmm2, xmm4
    movdqu xmm3, [rdi + 288]
    times_ xmm6, xmm3, xmm0, xmm1, xmm2, xmm4
    movdqu xmm3, [rdi + 272]
    times_ xmm7, xmm3, xmm0, xmm1, xmm2, xmm4
    movdqu xmm3, [rdi + 256]
    times_ xmm8, xmm3, xmm0, xmm1, xmm2, xmm4
    join_ xmm0, xmm1, xmm2, xmm4
    reduce_ xmm0, xmm1, xmm4, xmm14
    movdqa xmm12, xmm1
    add rsi, 64
    add rdx, 64
    sub rcx, 64
    jmp 10b
40: cmp rcx, 16
    jb 50f
    paddd xmm13, xmm11
    movdqa xmm0, xmm13
    pshufb xmm0, xmm15
    call 80f
    movdqu xmm5, [rsi]
    pxor xmm0, xmm5
    movdqu [rdx], xmm0
    test r9, r9
    jz 41f
    movdqa xmm5, xmm0
41: pshufb xmm5, xmm15
    pxor xmm12, xmm5
    call 70f
    add rsi, 16
    add rdx, 16
    sub rcx, 16
    jmp 40b
50: test rcx, rcx
    jz 60f
    # the last bytes, by way of the room at r8 + 64
    pxor xmm5, xmm5
    movdqu [r8 + 64], xmm5
    xor r10d, r10d
51: movzx eax, byte ptr [rsi + r10]
    mov [r8 + r10 + 64], al
    add r10, 1
    cmp r10, rcx
    jne 51b
    paddd xmm13, xmm11
    movdqa xmm0, xmm13
    pshufb xmm0, xmm15
    movdqu xmm5, [r8 + 64]
    call 80f
    pxor xmm0, xmm5
    movdqu [r8 + 64], xmm0
    xor r10d, r10d
52: mov al, [r8 + r10 + 64]
    mov [rdx + r10], al
    add r10, 1
    cmp r10, rcx
    jne 52b
    test r9, r9
    jz 54f
53: mov byte ptr [r8 + r10 + 64], 0
    add r10, 1
    cmp r10, 16
    jb 53b
    movdqu xmm5, [r8 + 64]
54: pshufb xmm5, xmm15
    pxor xmm12, xmm5
    call 70f
60: mov rax, [r8 + 48]
    shl rax, 3
    shl r11, 3
    movq xmm0, r11
    movq xmm1, rax
    punpcklqdq xmm0, xmm1
    pxor xmm12, xmm0
    call 70f
    pshufb xmm12, xmm15
    movdqu xmm0, [r8 + 80]
    pxor xmm12, xmm0
    movdqu [r8 + 32], xmm12
    pxor xmm0, xmm0
    movdqu [r8 + 64], xmm0
    movdqu [r8 + 80], xmm0
    jmp 99f
70: # xmm12 times the hash key
    movdqu xmm3, [rdi + 256]
    pxor xmm0, xmm0
    pxor xmm1, xmm1
    pxor xmm2, xmm2
    times_ xmm12, xmm3, xmm0, xmm1, xmm2, xmm4
    join_ xmm0, xmm1, xmm2, xmm4
    reduce_ xmm0, xmm1, xmm4, xmm14
    movdqa xmm12, xmm1
    ret
80: # one block, xmm0
    mov rax, [rdi]
    lea r10, [rdi + 16]
    movdqu xmm4, [r10]
    pxor xmm0, xmm4
81: add r10, 16
    movdqu xmm4, [r10]
    sub rax, 1
    jz 82f
    aesenc xmm0, xmm4
    jmp 81b
82: aesenclast xmm0, xmm4
    ret
90: .byte 15,14,13,12,11,10,9,8,7,6,5,4,3,2,1,0
91: .quad 1, 0xc200000000000000
92: .quad 1, 0
99:

# ---- Numbers modulo m, in Montgomery's form ----
# r8 -1/m modulo 2^64, r9 how many words of 64 bits, rcx m, rdi the result, rsi a, rdx b, r10 room for r9 + 2 words.
k_mont_mul:
    push rbx
    push rbp
    push r12
    push r13
    push r14
    push r15
    mov rbx, rdx
    mov rbp, r9
    lea r9, [rbp + 2]
    xor eax, eax
1:  mov [r10 + r9 * 8 - 8], rax
    sub r9, 1
    jnz 1b
    xor r15d, r15d                  # which word of b
2:  mov r12, [rbx + r15 * 8]
    xor r11d, r11d
    xor r13d, r13d                  # carry
3:  mov rax, [rsi + r11 * 8]
    mul r12
    add rax, r13
    adc rdx, 0
    add [r10 + r11 * 8], rax
    adc rdx, 0
    mov r13, rdx
    add r11, 1
    cmp r11, rbp
    jne 3b
    xor eax, eax
    add [r10 + rbp * 8], r13
    adc rax, 0
    mov [r10 + rbp * 8 + 8], rax
    mov r12, [r10]
    imul r12, r8
    mov rax, [rcx]
    mul r12
    add rax, [r10]
    adc rdx, 0
    mov r13, rdx
    mov r11d, 1
    cmp r11, rbp
    je 5f
4:  mov rax, [rcx + r11 * 8]
    mul r12
    add rax, r13
    adc rdx, 0
    add rax, [r10 + r11 * 8]
    adc rdx, 0
    mov r13, rdx
    mov [r10 + r11 * 8 - 8], rax
    add r11, 1
    cmp r11, rbp
    jne 4b
5:  xor eax, eax
    add r13, [r10 + rbp * 8]
    adc rax, [r10 + rbp * 8 + 8]
    mov [r10 + rbp * 8 - 8], r13
    mov [r10 + rbp * 8], rax
    add r15, 1
    cmp r15, rbp
    jne 2b
    # less m, unless that is below 0
    xor r11d, r11d
    mov r9, rbp
    xor edx, edx                    # borrow
6:  mov rax, [r10 + r11 * 8]
    neg rdx
    sbb rax, [rcx + r11 * 8]
    sbb rdx, rdx
    neg rdx
    mov [rdi + r11 * 8], rax
    add r11, 1
    sub r9, 1
    jnz 6b
    mov rax, [r10 + rbp * 8]
    sub rax, rdx
    sbb r12, r12                    # all ones: it was below m
    xor r11d, r11d
7:  mov rax, [rdi + r11 * 8]
    mov rdx, [r10 + r11 * 8]
    xor rdx, rax
    and rdx, r12
    xor rax, rdx
    mov [rdi + r11 * 8], rax
    add r11, 1
    cmp r11, rbp
    jne 7b
    pop r15
    pop r14
    pop r13
    pop r12
    pop rbp
    pop rbx

# rdi = rsi + rdx modulo rcx; r9 words; r10 room for r9 words
k_mod_add:
    push rbx
    push r12
    xor r11d, r11d
    xor eax, eax
    xor ebx, ebx
1:  mov r8, [rsi + r11 * 8]
    neg rax
    adc r8, [rdx + r11 * 8]
    sbb rax, rax
    neg rax
    mov [r10 + r11 * 8], r8
    neg rbx
    sbb r8, [rcx + r11 * 8]
    sbb rbx, rbx
    neg rbx
    mov [rdi + r11 * 8], r8
    add r11, 1
    cmp r11, r9
    jne 1b
    sub rax, rbx
    sbb r12, r12
    xor r11d, r11d
2:  mov rax, [rdi + r11 * 8]
    mov r8, [r10 + r11 * 8]
    xor r8, rax
    and r8, r12
    xor rax, r8
    mov [rdi + r11 * 8], rax
    add r11, 1
    cmp r11, r9
    jne 2b
    pop r12
    pop rbx

# rdi = rsi - rdx modulo rcx; r9 words
k_mod_sub:
    xor r11d, r11d
    xor eax, eax
1:  mov r8, [rsi + r11 * 8]
    neg rax
    sbb r8, [rdx + r11 * 8]
    sbb rax, rax
    neg rax
    mov [rdi + r11 * 8], r8
    add r11, 1
    cmp r11, r9
    jne 1b
    neg rax
    mov r10, rax                    # all ones: below 0, so m is added
    xor r11d, r11d
    xor eax, eax
2:  mov r8, [rcx + r11 * 8]
    and r8, r10
    neg rax
    adc r8, [rdi + r11 * 8]
    sbb rax, rax
    neg rax
    mov [rdi + r11 * 8], r8
    add r11, 1
    cmp r11, r9
    jne 2b

# rdi = the entry rdx of the table at rsi, whose entries have r9 words; rcx how many entries. All of them are read.
k_pick:
    xor r11d, r11d
1:  mov qword ptr [rdi + r11 * 8], 0
    add r11, 1
    cmp r11, r9
    jne 1b
    xor r8d, r8d
2:  mov rax, r8
    xor rax, rdx
    sub rax, 1
    sbb r10, r10                    # all ones: this one
    xor r11d, r11d
3:  mov rax, [rsi]
    and rax, r10
    or [rdi + r11 * 8], rax
    add rsi, 8
    add r11, 1
    cmp r11, r9
    jne 3b
    add r8, 1
    cmp r8, rcx
    jne 2b

# The entries rdi and rsi, of r9 words, change places if rdx is 1.
k_swap:
    neg rdx
    xor r11d, r11d
1:  mov rax, [rdi + r11 * 8]
    mov rcx, [rsi + r11 * 8]
    mov r8, rax
    xor r8, rcx
    and r8, rdx
    xor rax, r8
    xor rcx, r8
    mov [rdi + r11 * 8], rax
    mov [rsi + r11 * 8], rcx
    add r11, 1
    cmp r11, r9
    jne 1b

# ---- Memory and the processor ----
# rax = the word at rdi
k_word_at:
    mov rax, [rdi]
# the word at rdi = rsi
k_put_word:
    mov [rdi], rsi
# rax = 1 if the processor has the instructions of k_gcm (PCLMULQDQ, SSSE3, SSE4.1, AES)
k_knows_aes:
    push rbx
    mov eax, 1
    xor ecx, ecx
    cpuid
    mov eax, ecx
    and eax, 0x02080202
    xor ecx, ecx
    cmp eax, 0x02080202
    sete cl
    mov rax, rcx
    pop rbx
# rax = 1 if it has the instruction of k_crc32c (SSE4.2)
k_knows_crc32c:
    push rbx
    mov eax, 1
    xor ecx, ecx
    cpuid
    mov eax, ecx
    shr eax, 20
    and eax, 1
    pop rbx
# rax = the CRC-32C of the rsi bytes at rdi (for the broker's log, not for TLS)
k_crc32c:
    mov eax, 0xffffffff
1:  cmp rsi, 8
    jb 2f
    crc32 rax, qword ptr [rdi]
    add rdi, 8
    sub rsi, 8
    jmp 1b
2:  test rsi, rsi
    jz 3f
    crc32 eax, byte ptr [rdi]
    add rdi, 1
    sub rsi, 1
    jmp 2b
3:  not eax

k_end:
