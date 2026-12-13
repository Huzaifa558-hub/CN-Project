import hashlib
import hmac
import secrets


def hash_password(password):
    salt = secrets.token_bytes(16)
    digest = derive(password, salt)
    return salt.hex() + ":" + digest.hex()


def derive(password, salt):
    return hashlib.pbkdf2_hmac("sha256", password.encode(), salt, 600_000)


def verify(password, stored):
    salt, expected = stored.split(":")
    return hmac.compare_digest(derive(password, bytes.fromhex(salt)).hex(), expected)


def token_hash(token):
    return hashlib.sha256(token.encode()).hexdigest()
