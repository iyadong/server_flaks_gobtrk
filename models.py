from sqlalchemy import func
from passlib.hash import pbkdf2_sha256   # ← GANTI bcrypt -> pbkdf2_sha256
from extensions import db

class User(db.Model):
    __tablename__ = 'users'
    id         = db.Column(db.Integer, primary_key=True)
    name       = db.Column(db.String(120), nullable=False)
    email      = db.Column(db.String(120), unique=True, nullable=False, index=True)
    phone      = db.Column(db.String(40),  nullable=True)
    password   = db.Column(db.String(255), nullable=False)
    is_admin   = db.Column(db.Boolean, nullable=False, server_default="0")
    created_at = db.Column(db.DateTime, server_default=func.now())

    def set_password(self, raw: str):
        # hash password pakai pbkdf2_sha256 (tanpa limit 72 byte)
        self.password = pbkdf2_sha256.hash(raw)

    def check_password(self, raw: str) -> bool:
        return pbkdf2_sha256.verify(raw, self.password) 


class Pesanan(db.Model):
    __tablename__ = 'pesanan'
    id          = db.Column(db.Integer, primary_key=True)
    user_id     = db.Column(db.Integer, db.ForeignKey('users.id'), nullable=False, index=True)
    title       = db.Column(db.String(140), nullable=False)
    note        = db.Column(db.String(300), nullable=True)
    lat         = db.Column(db.Float, nullable=False)
    lon         = db.Column(db.Float, nullable=False)
    status      = db.Column(db.String(32), nullable=False, default='baru')  # baru/diproses/selesai/batal
    created_at  = db.Column(db.DateTime, server_default=func.now())
    updated_at  = db.Column(db.DateTime, server_default=func.now(), onupdate=func.now())

    user        = db.relationship('User', backref='pesanan')
