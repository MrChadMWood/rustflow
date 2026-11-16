"""PB-22 pure business kernel only; no scheduler, cache or publication authority."""
import hashlib


def cpu_digest(payload: bytes, hash_rounds: int) -> str:
    if type(payload) is not bytes or len(payload)!=4096 or type(hash_rounds) is not int or not 1<=hash_rounds<=4:
        raise ValueError('PB22_KERNEL_INPUT')
    state=b'0'*64
    for _ in range(hash_rounds):state=hashlib.sha256(payload+state).hexdigest().encode('ascii')
    return state.decode('ascii')
