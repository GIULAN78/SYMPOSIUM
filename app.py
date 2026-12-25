import re
from flask import Flask, render_template, request, redirect, url_for, session, flash, abort, send_from_directory, jsonify
from werkzeug.security import generate_password_hash, check_password_hash
from markupsafe import escape
from functools import wraps
from PIL import Image, ImageOps, UnidentifiedImageError
from zoneinfo import ZoneInfo
import sqlite3
import threading
import time
import os
from tipologie import GRUPPI as GRUPPI_TIPOLOGIE, TIPOLOGIE_PER_SLUG
from interessi import GRUPPI_INTERESSI, LINGUE
import io
import uuid
from datetime import datetime, date, timedelta

DATABASE_URL = os.environ.get("DATABASE_URL")
USA_PG = bool(DATABASE_URL)

if USA_PG:
    import psycopg2
    from psycopg2.extras import RealDictCursor
    IntegrityError = psycopg2.IntegrityError
else:
    IntegrityError = sqlite3.IntegrityError

R2_ENDPOINT = os.environ.get("R2_ENDPOINT")
R2_ACCESS_KEY_ID = os.environ.get("R2_ACCESS_KEY_ID")
R2_SECRET_ACCESS_KEY = os.environ.get("R2_SECRET_ACCESS_KEY")
R2_BUCKET = os.environ.get("R2_BUCKET")
R2_PUBLIC_URL = os.environ.get("R2_PUBLIC_URL")
R2_OK = all([R2_ENDPOINT, R2_ACCESS_KEY_ID, R2_SECRET_ACCESS_KEY, R2_BUCKET, R2_PUBLIC_URL])
_s3 = None

CRITERI = [
    ("descrizione", "Corrisponde alla descrizione"),
    ("accogliente", "È accogliente"),
    ("cibo", "Il cibo era buono"),
    ("servizio", "Servizio cordiale e veloce"),
    ("qualita_prezzo", "Buon rapporto qualità-prezzo"),
]

PREZZI = [
    ("0-10", "0-10 €"),
    ("10-25", "10-25 €"),
    ("25-40", "25-40 €"),
    ("40+", "Oltre 40 €"),
]

COMPAT = [
    (5, "Molto compatibile"),
    (4, "Compatibile"),
    (3, "Neutra"),
    (2, "Poco compatibile"),
    (1, "Per niente"),
]

FASCE = [
    ("mattina", "Mattina", "5:00-12:00"),
    ("pranzo", "Pranzo", "12:00-15:30"),
    ("pomeriggio", "Pomeriggio", "15:30-18:30"),
    ("sera", "Sera", "18:30-22:30"),
    ("seconda_serata", "Seconda serata", "22:30-5:00"),
]

app = Flask(__name__)
app.secret_key = os.environ.get("SECRET_KEY", "chiave-di-sviluppo")
from datetime import timedelta as _timedelta_login
app.config["PERMANENT_SESSION_LIFETIME"] = _timedelta_login(days=90)


@app.before_request
def _accesso_duraturo():
    session.permanent = True

app.jinja_env.globals["chiave_debole"] = not os.environ.get("SECRET_KEY", "").strip()
app.config["MAX_CONTENT_LENGTH"] = 12 * 1024 * 1024
DB_PATH = os.path.join(os.path.dirname(os.path.abspath(__file__)), "symposium.db")


def get_s3():
    global _s3
    if _s3 is None:
        import boto3
        _s3 = boto3.client(
            "s3",
            endpoint_url=R2_ENDPOINT,
            aws_access_key_id=R2_ACCESS_KEY_ID,
            aws_secret_access_key=R2_SECRET_ACCESS_KEY,
            region_name="auto",
        )
    return _s3


def salva_foto(file, cartella):
    if not file or not file.filename:
        return None
    if not R2_OK:
        flash("Il caricamento delle foto non è configurato.")
        return None
    try:
        img = Image.open(file.stream)
        img = ImageOps.exif_transpose(img).convert("RGB")
        img.thumbnail((1200, 1200))
        buf = io.BytesIO()
        img.save(buf, "JPEG", quality=85)
        buf.seek(0)
    except (UnidentifiedImageError, OSError):
        flash("Il file scelto non è un'immagine valida.")
        return None
    chiave = f"{cartella}/{uuid.uuid4().hex}.jpg"
    try:
        get_s3().upload_fileobj(
            buf, R2_BUCKET, chiave,
            ExtraArgs={"ContentType": "image/jpeg", "CacheControl": "public, max-age=31536000"},
        )
    except Exception:
        flash("Errore nel caricamento della foto, riprova.")
        return None
    return f"{R2_PUBLIC_URL.rstrip('/')}/{chiave}"


@app.errorhandler(413)
def file_troppo_grande(e):
    flash("La foto è troppo pesante (massimo 12 MB).")
    return redirect(request.referrer or url_for("home"))


_POOL = None
_POOL_BLOCCO = threading.Lock()
_POOL_USO = {}


class _ConnPool:
    def __init__(self, conn, pool):
        self._c = conn
        self._p = pool
        self._chiusa = False

    def cursor(self, *a, **k):
        return self._c.cursor(*a, **k)

    def commit(self):
        self._c.commit()

    def rollback(self):
        self._c.rollback()

    def __getattr__(self, nome):
        return getattr(self._c, nome)

    def close(self):
        if self._chiusa:
            return
        self._chiusa = True
        try:
            if self._p is None:
                self._c.close()
                return
            self._c.rollback()
            _POOL_USO[id(self._c)] = time.time()
            self._p.putconn(self._c)
        except Exception:
            try:
                self._p.putconn(self._c, close=True)
            except Exception:
                pass


def _pg_connetti():
    global _POOL
    if _POOL is None:
        with _POOL_BLOCCO:
            if _POOL is None:
                from psycopg2.pool import ThreadedConnectionPool
                _POOL = ThreadedConnectionPool(1, 8, DATABASE_URL, cursor_factory=RealDictCursor)
    try:
        c = _POOL.getconn()
    except Exception:
        return _ConnPool(psycopg2.connect(DATABASE_URL, cursor_factory=RealDictCursor), None)
    try:
        if c.closed:
            raise RuntimeError("chiusa")
        if time.time() - _POOL_USO.get(id(c), 0) > 20:
            cur = c.cursor()
            cur.execute("SELECT 1")
            cur.close()
            c.rollback()
    except Exception:
        try:
            _POOL.putconn(c, close=True)
        except Exception:
            pass
        return _ConnPool(psycopg2.connect(DATABASE_URL, cursor_factory=RealDictCursor), None)
    return _ConnPool(c, _POOL)


def get_db():
    if USA_PG:
        return _pg_connetti()
    conn = sqlite3.connect(DB_PATH)
    conn.row_factory = sqlite3.Row
    return conn


def esegui(conn, sql, params=()):
    if USA_PG:
        cur = conn.cursor()
        cur.execute(sql.replace("?", "%s"), params)
        return cur
    return conn.execute(sql, params)


def inserisci(conn, sql, params=()):
    if USA_PG:
        cur = esegui(conn, sql + " RETURNING id", params)
        return cur.fetchone()["id"]
    return esegui(conn, sql, params).lastrowid


def aggiungi_colonna(conn, tabella, colonna, definizione):
    if USA_PG:
        esegui(conn, f"ALTER TABLE {tabella} ADD COLUMN IF NOT EXISTS {colonna} {definizione}")
    else:
        colonne = [r["name"] for r in esegui(conn, f"PRAGMA table_info({tabella})").fetchall()]
        if colonna not in colonne:
            esegui(conn, f"ALTER TABLE {tabella} ADD COLUMN {colonna} {definizione}")


def init_db():
    conn = get_db()
    pk = "SERIAL PRIMARY KEY" if USA_PG else "INTEGER PRIMARY KEY AUTOINCREMENT"

    esegui(conn, f"""
        CREATE TABLE IF NOT EXISTS utenti (
            id {pk},
            nome TEXT NOT NULL,
            email TEXT UNIQUE NOT NULL,
            password_hash TEXT,
            interessi TEXT,
            creato_il TEXT
        )
    """)
    aggiungi_colonna(conn, "utenti", "password_hash", "TEXT")
    aggiungi_colonna(conn, "utenti", "data_nascita", "TEXT")
    aggiungi_colonna(conn, "utenti", "citta", "TEXT")
    aggiungi_colonna(conn, "utenti", "professione", "TEXT")
    aggiungi_colonna(conn, "utenti", "formazione", "TEXT")
    aggiungi_colonna(conn, "utenti", "bio", "TEXT")
    aggiungi_colonna(conn, "utenti", "foto_url", "TEXT")
    aggiungi_colonna(conn, "utenti", "genere", "TEXT")
    aggiungi_colonna(conn, "utenti", "lingue", "TEXT")

    esegui(conn, f"""
        CREATE TABLE IF NOT EXISTS locali (
            id {pk},
            nome TEXT NOT NULL,
            indirizzo TEXT
        )
    """)

    esegui(conn, f"""
        CREATE TABLE IF NOT EXISTS tavoli (
            id {pk},
            tema TEXT NOT NULL,
            locale_id INTEGER REFERENCES locali (id),
            organizzatore_id INTEGER REFERENCES utenti (id),
            data_ora TEXT NOT NULL,
            obiettivo TEXT,
            posti_totali INTEGER DEFAULT 6,
            creato_il TEXT,
            citta TEXT,
            descrizione TEXT
        )
    """)
    aggiungi_colonna(conn, "tavoli", "citta", "TEXT")
    aggiungi_colonna(conn, "tavoli", "descrizione", "TEXT")
    aggiungi_colonna(conn, "tavoli", "min_partecipanti", "INTEGER")
    aggiungi_colonna(conn, "tavoli", "eta_min", "INTEGER")
    aggiungi_colonna(conn, "tavoli", "eta_max", "INTEGER")
    aggiungi_colonna(conn, "tavoli", "foto_url", "TEXT")
    aggiungi_colonna(conn, "tavoli", "tipologia", "TEXT")
    aggiungi_colonna(conn, "locali", "google_place_id", "TEXT")
    aggiungi_colonna(conn, "utenti", "ultimo_bonus", "TEXT")
    aggiungi_colonna(conn, "utenti", "streak_bonus", "INTEGER")
    aggiungi_colonna(conn, "utenti", "google_id", "TEXT")
    aggiungi_colonna(conn, "utenti", "invitato_da", "INTEGER")
    aggiungi_colonna(conn, "utenti", "facebook_id", "TEXT")
    esegui(conn, f"""
        CREATE TABLE IF NOT EXISTS login_tentativi (
            id {pk},
            email TEXT,
            ip TEXT,
            creato_il TEXT
        )
    """)
    aggiungi_colonna(conn, "tavoli", "in_evidenza_fino", "TEXT")
    aggiungi_colonna(conn, "locali", "partner", "INTEGER DEFAULT 0")
    aggiungi_colonna(conn, "locali", "sconto", "TEXT")
    esegui(conn, f"""
        CREATE TABLE IF NOT EXISTS richieste_locali (
            id {pk},
            nome_locale TEXT,
            citta TEXT,
            referente TEXT,
            email TEXT,
            telefono TEXT,
            messaggio TEXT,
            creato_il TEXT
        )
    """)
    aggiungi_colonna(conn, "utenti", "instagram", "TEXT")
    aggiungi_colonna(conn, "utenti", "archetipo", "TEXT")
    aggiungi_colonna(conn, "utenti", "mostra_segno", "INTEGER")
    aggiungi_colonna(conn, "utenti", "mostra_nascita", "INTEGER DEFAULT 0")
    aggiungi_colonna(conn, "utenti", "classifica_visibile", "INTEGER")
    esegui(conn, f"""
        CREATE TABLE IF NOT EXISTS match_origine (
            id {pk},
            utente_a INTEGER,
            utente_b INTEGER,
            tavolo_id INTEGER,
            creato_il TEXT,
            UNIQUE (utente_a, utente_b)
        )
    """)
    aggiungi_colonna(conn, "utenti", "termini_il", "TEXT")
    aggiungi_colonna(conn, "tavoli", "alx_pagati", "INTEGER DEFAULT 0")
    esegui(conn, f"""
        CREATE TABLE IF NOT EXISTS rimborsi_pendenti (
            id {pk},
            utente_id INTEGER,
            importo INTEGER,
            motivo TEXT,
            creato_il TEXT
        )
    """)
    esegui(conn, f"""
        CREATE TABLE IF NOT EXISTS ricordi_tavolo (
            id {pk},
            tavolo_id INTEGER,
            utente_id INTEGER,
            foto_url TEXT,
            creato_il TEXT
        )
    """)
    aggiungi_colonna(conn, "tavoli", "dopo_cena", "TEXT")
    esegui(conn, f"""
        CREATE TABLE IF NOT EXISTS ospiti_tavolo (
            id {pk},
            tavolo_id INTEGER,
            utente_id INTEGER,
            nome TEXT,
            creato_il TEXT,
            UNIQUE (tavolo_id, utente_id)
        )
    """)
    esegui(conn, f"""
        CREATE TABLE IF NOT EXISTS wallet_alx (
            id {pk},
            utente_id INTEGER UNIQUE,
            saldo INTEGER DEFAULT 0,
            creato_il TEXT
        )
    """)
    esegui(conn, f"""
        CREATE TABLE IF NOT EXISTS quote_ingresso (
            id {pk},
            tavolo_id INTEGER,
            utente_id INTEGER,
            importo INTEGER,
            creato_il TEXT
        )
    """)
    esegui(conn, f"""
        CREATE TABLE IF NOT EXISTS stateri_lotti (
            id {pk},
            utente_id INTEGER,
            residuo INTEGER,
            scade_il TEXT,
            creato_il TEXT,
            avvisato INTEGER DEFAULT 0
        )
    """)
    esegui(conn, f"""
        CREATE TABLE IF NOT EXISTS wallet_alx_mov (
            id {pk},
            utente_id INTEGER,
            tipo TEXT,
            importo INTEGER,
            creato_il TEXT
        )
    """)
    esegui(conn, f"""
        CREATE TABLE IF NOT EXISTS premi_banchetto (
            id {pk},
            tavolo_id INTEGER UNIQUE,
            utente_id INTEGER,
            importo INTEGER,
            creato_il TEXT
        )
    """)
    esegui(conn, f"""
        CREATE TABLE IF NOT EXISTS premi_traguardi (
            id {pk},
            utente_id INTEGER,
            chiave TEXT,
            importo INTEGER,
            creato_il TEXT,
            UNIQUE (utente_id, chiave)
        )
    """)
    esegui(conn, f"""
        CREATE TABLE IF NOT EXISTS unioni_account (
            id {pk},
            destino_id INTEGER,
            origine_id INTEGER,
            token_hash TEXT,
            scade_il TEXT,
            usato INTEGER DEFAULT 0,
            creato_il TEXT
        )
    """)
    esegui(conn, f"""
        CREATE TABLE IF NOT EXISTS premi_inviti (
            id {pk},
            invitato_id INTEGER UNIQUE,
            invitante_id INTEGER,
            importo INTEGER,
            creato_il TEXT
        )
    """)
    esegui(conn, f"""
        CREATE TABLE IF NOT EXISTS push_iscrizioni (
            id {pk},
            utente_id INTEGER,
            endpoint TEXT NOT NULL,
            p256dh TEXT,
            auth TEXT,
            creato_il TEXT
        )
    """)
    esegui(conn, f"""
        CREATE TABLE IF NOT EXISTS push_chiavi (
            id {pk},
            privata TEXT NOT NULL,
            pubblica TEXT NOT NULL
        )
    """)
    aggiungi_colonna(conn, "tavoli", "spesa_indicativa", "INTEGER")
    aggiungi_colonna(conn, "utenti", "notif_promemoria", "INTEGER DEFAULT 1")
    aggiungi_colonna(conn, "utenti", "notif_ci_manchi", "INTEGER DEFAULT 1")
    aggiungi_colonna(conn, "utenti", "notif_zona", "INTEGER DEFAULT 0")
    aggiungi_colonna(conn, "utenti", "silenzio_da", "INTEGER DEFAULT 22")
    aggiungi_colonna(conn, "utenti", "silenzio_a", "INTEGER DEFAULT 8")
    aggiungi_colonna(conn, "utenti", "ultimo_accesso", "TEXT")
    aggiungi_colonna(conn, "utenti", "ultimo_ci_manchi", "TEXT")
    aggiungi_colonna(conn, "utenti", "ultimo_riepilogo", "TEXT")
    esegui(conn, f"""
        CREATE TABLE IF NOT EXISTS promemoria_inviati (
            id {pk},
            utente_id INTEGER,
            tavolo_id INTEGER,
            tipo TEXT,
            creato_il TEXT,
            UNIQUE (utente_id, tavolo_id, tipo)
        )
    """)
    aggiungi_colonna(conn, "utenti", "match_visibile", "INTEGER")
    esegui(conn, f"""
        CREATE TABLE IF NOT EXISTS match_scartati (
            id {pk},
            utente_id INTEGER,
            scartato_id INTEGER,
            UNIQUE (utente_id, scartato_id)
        )
    """)
    aggiungi_colonna(conn, "utenti", "email_verificata", "INTEGER")
    aggiungi_colonna(conn, "utenti", "profilo_verificato", "INTEGER")
    aggiungi_colonna(conn, "utenti", "tema_scuro", "INTEGER")
    esegui(conn, f"""
        CREATE TABLE IF NOT EXISTS verifica_email (
            id {pk},
            utente_id INTEGER,
            token_hash TEXT NOT NULL,
            scade_il TEXT,
            usato INTEGER DEFAULT 0,
            creato_il TEXT
        )
    """)
    aggiungi_colonna(conn, "tavoli", "cerchio_id", "INTEGER")
    esegui(conn, f"""
        CREATE TABLE IF NOT EXISTS cerchi (
            id {pk},
            nome TEXT NOT NULL,
            creatore_id INTEGER,
            creato_il TEXT,
            modello_tema TEXT,
            modello_tipologia TEXT,
            modello_locale TEXT,
            modello_citta TEXT,
            modello_posti INTEGER,
            modello_eta_min INTEGER,
            modello_eta_max INTEGER,
            modello_quando TEXT
        )
    """)
    esegui(conn, f"""
        CREATE TABLE IF NOT EXISTS cerchio_membri (
            id {pk},
            cerchio_id INTEGER,
            utente_id INTEGER,
            stato TEXT,
            UNIQUE (cerchio_id, utente_id)
        )
    """)
    esegui(conn, f"""
        CREATE TABLE IF NOT EXISTS cerchio_posti (
            id {pk},
            tavolo_id INTEGER,
            utente_id INTEGER,
            stato TEXT,
            scade_il TEXT,
            UNIQUE (tavolo_id, utente_id)
        )
    """)
    aggiungi_colonna(conn, "utenti", "inviti_extra", "INTEGER DEFAULT 0")
    esegui(conn, f"""
        CREATE TABLE IF NOT EXISTS inviti (
            id {pk},
            tavolo_id INTEGER,
            da_id INTEGER,
            a_id INTEGER,
            creato_il TEXT,
            UNIQUE (tavolo_id, a_id)
        )
    """)
    esegui(conn, """
        CREATE TABLE IF NOT EXISTS google_uso (
            giorno TEXT PRIMARY KEY,
            n INTEGER DEFAULT 0
        )
    """)
    aggiungi_colonna(conn, "tavoli", "raggio_km", "INTEGER")
    aggiungi_colonna(conn, "tavoli", "gusto_limite", "INTEGER DEFAULT 0")
    esegui(conn, """
        CREATE TABLE IF NOT EXISTS immagini_tipologie (
            slug TEXT PRIMARY KEY,
            url TEXT
        )
    """)

    esegui(conn, f"""
        CREATE TABLE IF NOT EXISTS iscrizioni (
            id {pk},
            tavolo_id INTEGER REFERENCES tavoli (id),
            utente_id INTEGER REFERENCES utenti (id),
            iscritto_il TEXT,
            UNIQUE (tavolo_id, utente_id)
        )
    """)

    esegui(conn, f"""
        CREATE TABLE IF NOT EXISTS messaggi (
            id {pk},
            tavolo_id INTEGER REFERENCES tavoli (id),
            utente_id INTEGER REFERENCES utenti (id),
            testo TEXT NOT NULL,
            creato_il TEXT
        )
    """)

    esegui(conn, f"""
        CREATE TABLE IF NOT EXISTS valutazioni_locale (
            id {pk},
            tavolo_id INTEGER REFERENCES tavoli (id),
            utente_id INTEGER REFERENCES utenti (id),
            locale_id INTEGER REFERENCES locali (id),
            voto INTEGER NOT NULL,
            creato_il TEXT,
            UNIQUE (tavolo_id, utente_id)
        )
    """)
    aggiungi_colonna(conn, "valutazioni_locale", "fascia_prezzo", "TEXT")

    esegui(conn, f"""
        CREATE TABLE IF NOT EXISTS valutazioni_criteri (
            id {pk},
            tavolo_id INTEGER REFERENCES tavoli (id),
            utente_id INTEGER REFERENCES utenti (id),
            criterio TEXT NOT NULL,
            voto INTEGER NOT NULL,
            UNIQUE (tavolo_id, utente_id, criterio)
        )
    """)

    esegui(conn, f"""
        CREATE TABLE IF NOT EXISTS presenze (
            id {pk},
            tavolo_id INTEGER REFERENCES tavoli (id),
            segnalatore_id INTEGER REFERENCES utenti (id),
            utente_id INTEGER REFERENCES utenti (id),
            presente INTEGER NOT NULL,
            UNIQUE (tavolo_id, segnalatore_id, utente_id)
        )
    """)

    esegui(conn, f"""
        CREATE TABLE IF NOT EXISTS compatibilita (
            id {pk},
            tavolo_id INTEGER REFERENCES tavoli (id),
            da_utente INTEGER REFERENCES utenti (id),
            a_utente INTEGER REFERENCES utenti (id),
            punteggio INTEGER NOT NULL,
            UNIQUE (tavolo_id, da_utente, a_utente)
        )
    """)

    esegui(conn, f"""
        CREATE TABLE IF NOT EXISTS assenze (
            id {pk},
            tavolo_id INTEGER REFERENCES tavoli (id),
            utente_id INTEGER REFERENCES utenti (id),
            creato_il TEXT,
            UNIQUE (tavolo_id, utente_id)
        )
    """)

    aggiungi_colonna(conn, "utenti", "notif_tavoli", "INTEGER DEFAULT 1")
    aggiungi_colonna(conn, "utenti", "in_pausa", "INTEGER DEFAULT 0")
    aggiungi_colonna(conn, "tavoli", "avviso_pochi", "INTEGER DEFAULT 0")
    esegui(conn, f"""
        CREATE TABLE IF NOT EXISTS preferiti_utenti (
            id {pk},
            utente_id INTEGER REFERENCES utenti (id),
            salvato_id INTEGER REFERENCES utenti (id),
            UNIQUE (utente_id, salvato_id)
        )
    """)
    esegui(conn, f"""
        CREATE TABLE IF NOT EXISTS host_seguiti (
            id {pk},
            utente_id INTEGER REFERENCES utenti (id),
            host_id INTEGER REFERENCES utenti (id),
            UNIQUE (utente_id, host_id)
        )
    """)
    esegui(conn, f"""
        CREATE TABLE IF NOT EXISTS messaggi_privati (
            id {pk},
            da_utente INTEGER REFERENCES utenti (id),
            a_utente INTEGER REFERENCES utenti (id),
            testo TEXT NOT NULL,
            creato_il TEXT,
            letto INTEGER DEFAULT 0
        )
    """)
    aggiungi_colonna(conn, "tavoli", "su_richiesta", "INTEGER DEFAULT 0")
    esegui(conn, f"""
        CREATE TABLE IF NOT EXISTS richieste (
            id {pk},
            tavolo_id INTEGER REFERENCES tavoli (id),
            utente_id INTEGER REFERENCES utenti (id),
            stato TEXT NOT NULL,
            creato_il TEXT,
            UNIQUE (tavolo_id, utente_id)
        )
    """)
    aggiungi_colonna(conn, "assenze", "penale", "INTEGER DEFAULT 0")
    aggiungi_colonna(conn, "utenti", "premium", "INTEGER DEFAULT 0")
    aggiungi_colonna(conn, "tavoli", "esclusivo", "INTEGER DEFAULT 0")
    aggiungi_colonna(conn, "tavoli", "mood", "TEXT")
    esegui(conn, "CREATE TABLE IF NOT EXISTS impostazioni (chiave TEXT PRIMARY KEY, valore TEXT)")
    aggiungi_colonna(conn, "tavoli", "lat", "DOUBLE PRECISION")
    aggiungi_colonna(conn, "tavoli", "lng", "DOUBLE PRECISION")
    aggiungi_colonna(conn, "tavoli", "a_casa", "INTEGER DEFAULT 0")
    aggiungi_colonna(conn, "tavoli", "indirizzo_casa", "TEXT")

    esegui(conn, f"""
        CREATE TABLE IF NOT EXISTS notifiche (
            id {pk},
            utente_id INTEGER REFERENCES utenti (id),
            tipo TEXT,
            titolo TEXT,
            testo TEXT,
            link TEXT,
            da_utente INTEGER,
            creato_il TEXT,
            letta INTEGER DEFAULT 0
        )
    """)

    esegui(conn, f"""
        CREATE TABLE IF NOT EXISTS preferiti (
            id {pk},
            tavolo_id INTEGER REFERENCES tavoli (id),
            utente_id INTEGER REFERENCES utenti (id),
            UNIQUE (tavolo_id, utente_id)
        )
    """)

    esegui(conn, f"""
        CREATE TABLE IF NOT EXISTS locali_seguiti (
            id {pk},
            locale_id INTEGER REFERENCES locali (id),
            utente_id INTEGER REFERENCES utenti (id),
            UNIQUE (locale_id, utente_id)
        )
    """)

    esegui(conn, f"""
        CREATE TABLE IF NOT EXISTS amici (
            id {pk},
            utente_id INTEGER REFERENCES utenti (id),
            amico_id INTEGER REFERENCES utenti (id),
            UNIQUE (utente_id, amico_id)
        )
    """)

    esegui(conn, f"""
        CREATE TABLE IF NOT EXISTS bloccati (
            id {pk},
            utente_id INTEGER REFERENCES utenti (id),
            bloccato_id INTEGER REFERENCES utenti (id),
            UNIQUE (utente_id, bloccato_id)
        )
    """)

    esegui(conn, f"""
        CREATE TABLE IF NOT EXISTS segnalazioni (
            id {pk},
            da_utente INTEGER REFERENCES utenti (id),
            utente_id INTEGER REFERENCES utenti (id),
            motivo TEXT,
            creato_il TEXT
        )
    """)

    aggiungi_colonna(conn, "utenti", "sospeso", "INTEGER DEFAULT 0")
    aggiungi_colonna(conn, "utenti", "id_alexandria", "BIGINT")
    aggiungi_colonna(conn, "utenti", "premium_fino", "TEXT")
    aggiungi_colonna(conn, "utenti", "banner_nascosto_fino", "TEXT")
    aggiungi_colonna(conn, "utenti", "unisci_nascosto", "INTEGER DEFAULT 0")
    esegui(conn, f"""
        CREATE TABLE IF NOT EXISTS feedback_app (
            id {pk},
            utente_id INTEGER,
            risposta TEXT NOT NULL,
            testo TEXT,
            creato_il TEXT
        )
    """)
    esegui(conn, f"""
        CREATE TABLE IF NOT EXISTS reset_password (
            id {pk},
            utente_id INTEGER,
            token_hash TEXT NOT NULL,
            scade_il TEXT,
            usato INTEGER DEFAULT 0,
            creato_il TEXT
        )
    """)
    esegui(conn, f"""
        CREATE TABLE IF NOT EXISTS movimenti_alx (
            id {pk},
            utente_id INTEGER,
            tipo TEXT,
            importo INTEGER NOT NULL,
            creato_il TEXT
        )
    """)
    aggiungi_colonna(conn, "segnalazioni", "gestita", "INTEGER DEFAULT 0")
    esegui(conn, f"""
        CREATE TABLE IF NOT EXISTS modelli_tavolo (
            id {pk},
            utente_id INTEGER REFERENCES utenti (id),
            nome TEXT,
            tipologia TEXT,
            tema TEXT,
            locale TEXT,
            citta TEXT,
            lat DOUBLE PRECISION,
            lng DOUBLE PRECISION,
            posti INTEGER,
            minimo INTEGER,
            eta_min INTEGER,
            eta_max INTEGER,
            obiettivo TEXT,
            descrizione TEXT,
            spesa INTEGER,
            dopo_cena TEXT,
            raggio_km INTEGER,
            gusto_limite INTEGER DEFAULT 0,
            su_richiesta INTEGER DEFAULT 0,
            ripeti_giorni INTEGER DEFAULT 0,
            prossima_data TEXT,
            creato_il TEXT
        )
    """)
    aggiungi_colonna(conn, "modelli_tavolo", "cosa", "TEXT")
    aggiungi_colonna(conn, "modelli_tavolo", "giorno_sett", "INTEGER")
    aggiungi_colonna(conn, "modelli_tavolo", "ora", "TEXT")

    conn.commit()
    conn.close()


init_db()


def adesso_it():
    return datetime.now(ZoneInfo("Europe/Rome")).replace(tzinfo=None)


def e_concluso(data_ora):
    try:
        return datetime.fromisoformat(data_ora) + timedelta(hours=2) < adesso_it()
    except (ValueError, TypeError):
        return False


def fascia_di(data_ora):
    try:
        d = datetime.fromisoformat(data_ora)
    except (ValueError, TypeError):
        return None
    m = d.hour * 60 + d.minute
    if 5 * 60 <= m < 12 * 60:
        return "mattina"
    if 12 * 60 <= m < 15 * 60 + 30:
        return "pranzo"
    if 15 * 60 + 30 <= m < 18 * 60 + 30:
        return "pomeriggio"
    if 18 * 60 + 30 <= m < 22 * 60 + 30:
        return "sera"
    return "seconda_serata"


def affidabilita(assenze, partecipato):
    if not partecipato:
        return None
    if assenze == 0:
        return "Alta affidabilità"
    if assenze / partecipato <= 0.2:
        return "Affidabilità media"
    return "Affidabilità bassa"


def etichetta_compat(media):
    if media >= 4.5:
        return "Molto compatibile"
    if media >= 3.5:
        return "Compatibile"
    if media >= 2.5:
        return "Neutra"
    if media >= 1.5:
        return "Poco compatibile"
    return "Per niente compatibile"


def eta_da(data_nascita):
    try:
        n = date.fromisoformat(data_nascita)
    except (ValueError, TypeError):
        return None
    oggi = date.today()
    return oggi.year - n.year - ((oggi.month, oggi.day) < (n.month, n.day))


def set_interessi(testo):
    return {x.strip().lower() for x in (testo or "").split(",") if x.strip()}


def login_richiesto(f):
    @wraps(f)
    def wrapper(*args, **kwargs):
        if "utente_id" not in session:
            flash("Accedi per continuare.")
            return redirect(url_for("accedi"))
        return f(*args, **kwargs)
    return wrapper


@app.template_filter("data_it")
def data_it(valore):
    try:
        return datetime.fromisoformat(valore).strftime("%d/%m/%Y alle %H:%M")
    except (ValueError, TypeError):
        return valore


@app.template_filter("eta")
def eta_filtro(valore):
    return eta_da(valore)


@app.template_filter("percento")
def percento(positivi, totale):
    try:
        return int(round(positivi * 100 / totale))
    except (TypeError, ZeroDivisionError):
        return 0


@app.context_processor
def utente_corrente():
    return {"utente_nome": session.get("utente_nome"), "utente_id": session.get("utente_id")}


@app.after_request
def banner_valutazione(risposta):
    try:
        if (
            "utente_id" not in session
            or risposta.status_code != 200
            or risposta.mimetype != "text/html"
            or request.endpoint in (None, "static", "feedback_tavolo", "service_worker")
        ):
            return risposta

        uid = session["utente_id"]
        conn = get_db()
        righe = esegui(conn, """
            SELECT t.id, t.tema, t.data_ora
            FROM tavoli t
            JOIN iscrizioni i ON i.tavolo_id = t.id AND i.utente_id = ?
            WHERE NOT EXISTS (SELECT 1 FROM valutazioni_locale v WHERE v.tavolo_id = t.id AND v.utente_id = ?)
              AND NOT EXISTS (SELECT 1 FROM assenze a WHERE a.tavolo_id = t.id AND a.utente_id = ?)
            ORDER BY t.data_ora DESC
        """, (uid, uid, uid)).fetchall()
        conn.close()

        pendenti = [r for r in righe if e_concluso(r["data_ora"])]
        if not pendenti:
            return risposta

        primo = pendenti[0]
        altre = len(pendenti) - 1
        link = url_for("feedback_tavolo", tavolo_id=primo["id"])
        extra = f" (e altre {altre})" if altre > 0 else ""
        html = (
            '<div class="banner-feedback">'
            f'<span>📝 Com\'è andata la serata «{escape(primo["tema"])}»?{extra}</span>'
            f'<a class="btn-nuovo" href="{link}">Valuta ora</a>'
            '</div>'
        )

        testo = risposta.get_data(as_text=True)
        if "<main>" in testo:
            risposta.set_data(testo.replace("<main>", "<main>" + html, 1))
    except Exception:
        pass
    return risposta


@app.after_request
def campanella(risposta):
    try:
        if (
            "utente_id" not in session
            or risposta.status_code != 200
            or risposta.mimetype != "text/html"
            or request.endpoint in (None, "static", "service_worker")
        ):
            return risposta

        conn = get_db()
        n = esegui(conn, "SELECT COUNT(*) AS n FROM notifiche WHERE utente_id = ? AND letta = 0",
                   (session["utente_id"],)).fetchone()["n"]
        conn.close()

        badge = ""
        if n:
            badge = '<span class="campanella-n">' + (str(n) if n < 100 else "99+") + "</span>"
        html = '<a class="campanella" href="' + url_for("notifiche") + '" aria-label="Notifiche">🔔' + badge + "</a>"

        testo = risposta.get_data(as_text=True)
        if "</body>" in testo:
            risposta.set_data(testo.replace("</body>", html + "</body>", 1))
    except Exception:
        pass
    return risposta


def geocodifica(locale, citta):
    import json
    import time
    import urllib.parse
    import urllib.request
    for ricerca in (f"{locale}, {citta}, Italia", f"{citta}, Italia"):
        try:
            url = ("https://nominatim.openstreetmap.org/search?format=json&limit=1&countrycodes=it&q="
                   + urllib.parse.quote(ricerca))
            req = urllib.request.Request(url, headers={"User-Agent": "Symposium/1.0 (social eating app)"})
            with urllib.request.urlopen(req, timeout=5) as r:
                dati = json.loads(r.read().decode())
            if dati:
                return float(dati[0]["lat"]), float(dati[0]["lon"])
        except Exception:
            pass
        time.sleep(1)
    return None, None


@app.context_processor
def preferiti_corrente():
    if "utente_id" not in session or request.endpoint != "home":
        return {"preferiti_ids": set()}
    conn = get_db()
    righe = esegui(conn, "SELECT tavolo_id FROM preferiti WHERE utente_id = ?",
                   (session["utente_id"],)).fetchall()
    conn.close()
    return {"preferiti_ids": {r["tavolo_id"] for r in righe}}


def stato_preferiti(tavolo_id, locale_id):
    uid = session.get("utente_id")
    if not uid:
        return {"preferito": False, "segue_locale": False}
    conn = get_db()
    p = esegui(conn, "SELECT 1 AS ok FROM preferiti WHERE tavolo_id = ? AND utente_id = ?",
               (tavolo_id, uid)).fetchone()
    sl = None
    if locale_id:
        sl = esegui(conn, "SELECT 1 AS ok FROM locali_seguiti WHERE locale_id = ? AND utente_id = ?",
                    (locale_id, uid)).fetchone()
    conn.close()
    return {"preferito": p is not None, "segue_locale": sl is not None}


def relazioni_bloccate(conn, uid):
    a = esegui(conn, "SELECT bloccato_id AS x FROM bloccati WHERE utente_id = ?", (uid,)).fetchall()
    b = esegui(conn, "SELECT utente_id AS x FROM bloccati WHERE bloccato_id = ?", (uid,)).fetchall()
    return {r["x"] for r in a} | {r["x"] for r in b}


def utenti_oscurati():
    uid = session.get("utente_id")
    if not uid:
        return set()
    conn = get_db()
    r = relazioni_bloccate(conn, uid)
    conn.close()
    return r


def stato_relazione(altro_id):
    uid = session.get("utente_id")
    if not uid or uid == altro_id:
        return {"e_amico": False, "e_bloccato": False}
    conn = get_db()
    a = esegui(conn, "SELECT 1 AS ok FROM amici WHERE utente_id = ? AND amico_id = ?", (uid, altro_id)).fetchone()
    b = esegui(conn, "SELECT 1 AS ok FROM bloccati WHERE utente_id = ? AND bloccato_id = ?", (uid, altro_id)).fetchone()
    conn.close()
    return {"e_amico": a is not None, "e_bloccato": b is not None}


MOTIVI_SEGNALAZIONE = ("Comportamento inappropriato", "Sicurezza dei minori", "Profilo falso", "Spam", "Altro")


PREMIO_SIMPOSIARCA = 100
PREMIO_EROE = 150
PREMIO_SEMIDIVINITA = 250
TRAGUARDO_SEMIDIVINITA = 200
TRAGUARDI_ORGANIZZATORE = {5: 150, 10: 400}
TRAGUARDO_CONVITATO = 30
TRAGUARDO_EROE = 100
LIMITE_PREMI_SETTIMANA = 4
PREMIO_INVITO = 40
PREMIO_INVITATO = 20
PREMIO_BASE_BANCHETTO = 60
LIMITE_INVITI_MESE = 5


SCADENZA_GIORNI = {"regalo": 14, "chat": 14, "premio": 60, "invito": 60}
PREMIO_PARTECIPAZIONE = 10
PREMIO_FEEDBACK = 5
PREMIO_PROFILO = 20
AVVISO_SCADENZA_GIORNI = 3


def _nuovo_lotto(conn, uid, importo, tipo):
    giorni = SCADENZA_GIORNI.get(tipo)
    if not giorni or int(importo) <= 0:
        return
    ora = adesso_it()
    esegui(conn, "INSERT INTO stateri_lotti (utente_id, residuo, scade_il, creato_il, avvisato) VALUES (?, ?, ?, ?, 0)",
           (uid, int(importo), (ora + timedelta(days=giorni)).isoformat(), ora.isoformat()))


def _scadenze(conn, uid):
    ora = adesso_it().isoformat()
    perso = 0
    for l in esegui(conn, "SELECT id, residuo FROM stateri_lotti WHERE utente_id = ? AND residuo > 0 AND scade_il < ?",
                    (uid, ora)).fetchall():
        perso += int(l["residuo"])
        esegui(conn, "UPDATE stateri_lotti SET residuo = 0 WHERE id = ?", (l["id"],))
    if not perso:
        return 0
    r = esegui(conn, "SELECT saldo FROM wallet_alx WHERE utente_id = ?", (uid,)).fetchone()
    togli = min(perso, int(r["saldo"] or 0)) if r else 0
    if togli:
        esegui(conn, "UPDATE wallet_alx SET saldo = saldo - ? WHERE utente_id = ?", (togli, uid))
        esegui(conn, "INSERT INTO wallet_alx_mov (utente_id, tipo, importo, creato_il) VALUES (?, 'scadenza', ?, ?)",
               (uid, togli, ora))
    return togli


def _usa_lotti(conn, uid, importo):
    resto = int(importo)
    for l in esegui(conn, "SELECT id, residuo FROM stateri_lotti WHERE utente_id = ? AND residuo > 0 ORDER BY scade_il",
                    (uid,)).fetchall():
        if resto <= 0:
            break
        usa = min(resto, int(l["residuo"]))
        esegui(conn, "UPDATE stateri_lotti SET residuo = residuo - ? WHERE id = ?", (usa, l["id"]))
        resto -= usa


def _accredita_stateri(conn, uid, importo, tipo):
    if esegui(conn, "SELECT 1 AS ok FROM wallet_alx WHERE utente_id = ?", (uid,)).fetchone():
        esegui(conn, "UPDATE wallet_alx SET saldo = saldo + ? WHERE utente_id = ?", (importo, uid))
    else:
        esegui(conn, "INSERT INTO wallet_alx (utente_id, saldo, creato_il) VALUES (?, ?, ?)",
               (uid, importo, adesso_it().isoformat()))
    esegui(conn, "INSERT INTO wallet_alx_mov (utente_id, tipo, importo, creato_il) VALUES (?, ?, ?, ?)",
           (uid, tipo, importo, adesso_it().isoformat()))
    _nuovo_lotto(conn, uid, importo, tipo)


def _banchetto_riuscito(conn, t):
    """Concluso da almeno 24 ore, con almeno 3 partecipanti presenti (oltre all'organizzatore),
    di cui almeno 2 hanno confermato la presenza valutando il locale e almeno 2 non sono habitue'
    dei banchetti di quell'organizzatore."""
    try:
        if datetime.fromisoformat(t["data_ora"]) + timedelta(hours=26) >= adesso_it():
            return False
    except (ValueError, TypeError):
        return False
    righe = esegui(conn, """
        SELECT i.utente_id FROM iscrizioni i
        WHERE i.tavolo_id = ? AND i.utente_id != ?
          AND NOT EXISTS (SELECT 1 FROM assenze a WHERE a.tavolo_id = i.tavolo_id AND a.utente_id = i.utente_id)
    """, (t["id"], t["organizzatore_id"])).fetchall()
    presenti = [r["utente_id"] for r in righe]
    if len(presenti) < 3:
        return False
    confermati = [u for u in presenti if esegui(conn,
        "SELECT 1 AS ok FROM valutazioni_locale WHERE tavolo_id = ? AND utente_id = ?", (t["id"], u)).fetchone()]
    if len(confermati) < 2:
        return False
    nuovi = 0
    for u in presenti:
        prima = esegui(conn, """
            SELECT COUNT(*) AS n FROM iscrizioni i JOIN tavoli t2 ON t2.id = i.tavolo_id
            WHERE i.utente_id = ? AND t2.organizzatore_id = ? AND t2.id != ? AND t2.data_ora < ?
        """, (u, t["organizzatore_id"], t["id"], t["data_ora"])).fetchone()["n"]
        if int(prima) <= 2:
            nuovi += 1
    return nuovi >= 2


def _premio_invito(conn, invitato, invitante):
    # Premia invitante e invitato dopo il primo banchetto concluso dell'invitato.
    if not invitante or invitato == invitante:
        return False
    if esegui(conn, "SELECT 1 AS ok FROM premi_inviti WHERE invitato_id = ?", (invitato,)).fetchone():
        return False
    a = esegui(conn, "SELECT email_verificata FROM utenti WHERE id = ?", (invitato,)).fetchone()
    b = esegui(conn, "SELECT id FROM utenti WHERE id = ?", (invitante,)).fetchone()
    if not a or not b or not a["email_verificata"]:
        return False
    mese = (adesso_it() - timedelta(days=30)).isoformat()
    recenti = esegui(conn, "SELECT COUNT(*) AS n FROM premi_inviti WHERE invitante_id = ? AND creato_il >= ?",
                     (invitante, mese)).fetchone()["n"]
    if int(recenti) >= LIMITE_INVITI_MESE:
        return False
    esegui(conn, "INSERT INTO premi_inviti (invitato_id, invitante_id, importo, creato_il) VALUES (?, ?, ?, ?)",
           (invitato, invitante, PREMIO_INVITO, adesso_it().isoformat()))
    _accredita_stateri(conn, invitato, PREMIO_INVITATO, "invito")
    _accredita_stateri(conn, invitante, PREMIO_INVITO, "invito")
    notifica(conn, invitato, "invito", "Invito amico",
             "Hai ricevuto %d stateri: benvenuto in Symposium grazie all'invito di un amico." % PREMIO_INVITATO, url_for("wallet"))
    notifica(conn, invitante, "invito", "Invito amico",
             "Hai ricevuto %d stateri: un amico che hai invitato è entrato in Symposium." % PREMIO_INVITO,
             url_for("wallet"))
    return True


def assegna_premi(uid):
    """Assegna in stateri i premi maturati. Ritorna gli stateri accreditati in questa chiamata."""
    info = info_badge(uid)
    conn = get_db()
    totale = 0
    try:
        tavoli_miei = esegui(conn, """
            SELECT id, data_ora, organizzatore_id FROM tavoli
            WHERE organizzatore_id = ? ORDER BY data_ora
        """, (uid,)).fetchall()
        for t in tavoli_miei:
            if esegui(conn, "SELECT 1 AS ok FROM premi_banchetto WHERE tavolo_id = ?", (t["id"],)).fetchone():
                continue
            if not _banchetto_riuscito(conn, t):
                continue
            settimana = (adesso_it() - timedelta(days=7)).isoformat()
            recenti = esegui(conn, "SELECT COUNT(*) AS n FROM premi_banchetto WHERE utente_id = ? AND importo > 0 AND creato_il >= ?",
                             (uid, settimana)).fetchone()["n"]
            if int(recenti) >= LIMITE_PREMI_SETTIMANA:
                break
            eroe = info["serate"] >= 15 and info["organizzate"] >= 5
            semi = info["serate"] >= 30 and info["organizzate"] >= 10 and info["assenze"] == 0
            if semi:
                importo = PREMIO_SEMIDIVINITA
            elif eroe:
                importo = PREMIO_EROE
            elif info["organizzate"] >= 3:
                importo = PREMIO_SIMPOSIARCA
            else:
                importo = PREMIO_BASE_BANCHETTO
            esegui(conn, "INSERT INTO premi_banchetto (tavolo_id, utente_id, importo, creato_il) VALUES (?, ?, ?, ?)",
                   (t["id"], uid, importo, adesso_it().isoformat()))
            n_riusciti = esegui(conn, "SELECT COUNT(*) AS n FROM premi_banchetto WHERE utente_id = ?", (uid,)).fetchone()["n"]
            extra = TRAGUARDI_ORGANIZZATORE.get(int(n_riusciti), 0)
            if extra:
                esegui(conn, "INSERT INTO premi_traguardi (utente_id, chiave, importo, creato_il) VALUES (?, ?, ?, ?)",
                       (uid, "org%d" % int(n_riusciti), extra, adesso_it().isoformat()))
            dovuto = importo + extra
            if dovuto:
                _accredita_stateri(conn, uid, dovuto, "premio")
                totale += dovuto
        valide = [r for r in esegui(conn, """
            SELECT t.data_ora FROM iscrizioni i JOIN tavoli t ON t.id = i.tavolo_id
            WHERE i.utente_id = ?
              AND NOT EXISTS (SELECT 1 FROM assenze a WHERE a.tavolo_id = t.id AND a.utente_id = i.utente_id)
              AND (SELECT COUNT(*) FROM iscrizioni x WHERE x.tavolo_id = t.id) >= 4
        """, (uid,)).fetchall() if e_concluso(r["data_ora"])]
        organizzate = info["organizzate"]
        pr = esegui(conn, "SELECT foto_url, bio, interessi FROM utenti WHERE id = ?", (uid,)).fetchone()
        completo = bool(pr and (pr["foto_url"] or "").strip() and (pr["bio"] or "").strip() and (pr["interessi"] or "").strip())
        for chiave, ok, importo in (("profilo", completo, PREMIO_PROFILO),
                                    ("convitato", len(valide) >= 5, TRAGUARDO_CONVITATO),
                                    ("eroe", len(valide) >= 15 and organizzate >= 5, TRAGUARDO_EROE),
                                    ("semidivinita", len(valide) >= 30 and organizzate >= 10 and info["assenze"] == 0, TRAGUARDO_SEMIDIVINITA)):
            if not ok:
                continue
            if esegui(conn, "SELECT 1 AS ok FROM premi_traguardi WHERE utente_id = ? AND chiave = ?", (uid, chiave)).fetchone():
                continue
            esegui(conn, "INSERT INTO premi_traguardi (utente_id, chiave, importo, creato_il) VALUES (?, ?, ?, ?)",
                   (uid, chiave, importo, adesso_it().isoformat()))
            _accredita_stateri(conn, uid, importo, "premio")
            totale += importo
        part = [r for r in esegui(conn, """
            SELECT t.id, t.data_ora FROM iscrizioni i JOIN tavoli t ON t.id = i.tavolo_id
            WHERE i.utente_id = ? AND COALESCE(t.organizzatore_id, 0) != i.utente_id
              AND NOT EXISTS (SELECT 1 FROM assenze a WHERE a.tavolo_id = t.id AND a.utente_id = i.utente_id)
              AND (SELECT COUNT(*) FROM iscrizioni x WHERE x.tavolo_id = t.id) >= 4
            ORDER BY t.data_ora
        """, (uid,)).fetchall() if e_concluso(r["data_ora"])]
        for n, r in enumerate(part, 1):
            chiave = "part%d" % r["id"]
            if esegui(conn, "SELECT 1 AS ok FROM premi_traguardi WHERE utente_id = ? AND chiave = ?", (uid, chiave)).fetchone():
                continue
            extra = 100 if n % 10 == 0 else (30 if n % 5 == 0 and n > 5 else 0)
            importo = PREMIO_PARTECIPAZIONE + extra
            esegui(conn, "INSERT INTO premi_traguardi (utente_id, chiave, importo, creato_il) VALUES (?, ?, ?, ?)",
                   (uid, chiave, importo, adesso_it().isoformat()))
            _accredita_stateri(conn, uid, importo, "premio")
            totale += importo
        mio = esegui(conn, "SELECT invitato_da FROM utenti WHERE id = ?", (uid,)).fetchone()
        if mio and mio["invitato_da"] and _premio_invito(conn, uid, mio["invitato_da"]):
            totale += PREMIO_INVITATO
        for inv in esegui(conn, "SELECT id FROM utenti WHERE invitato_da = ?", (uid,)).fetchall():
            if _premio_invito(conn, inv["id"], uid):
                totale += PREMIO_INVITO
        conn.commit()
    except Exception:
        conn.rollback()
        totale = 0
    finally:
        conn.close()
    return totale


@app.before_request
def premi_automatici():
    try:
        if request.method != "GET" or "utente_id" not in session or request.endpoint not in ("home", "wallet"):
            return
        ultimo = session.get("premi_ts")
        if ultimo and datetime.fromisoformat(ultimo) > adesso_it() - timedelta(minutes=30):
            return
        session["premi_ts"] = adesso_it().isoformat()
        n = assegna_premi(session["utente_id"])
        if n:
            flash("🏆 Hai ricevuto %d stateri di premio per i tuoi banchetti!" % n)
    except Exception:
        pass


def info_badge(utente_id):
    conn = get_db()
    righe = esegui(conn, """
        SELECT t.data_ora, t.organizzatore_id
        FROM iscrizioni i
        JOIN tavoli t ON t.id = i.tavolo_id
        WHERE i.utente_id = ?
          AND NOT EXISTS (SELECT 1 FROM assenze a WHERE a.tavolo_id = t.id AND a.utente_id = ?)
    """, (utente_id, utente_id)).fetchall()
    n_val = esegui(conn, "SELECT COUNT(*) AS n FROM valutazioni_locale WHERE utente_id = ?",
                   (utente_id,)).fetchone()["n"]
    n_ass = esegui(conn, "SELECT COUNT(*) AS n FROM assenze WHERE utente_id = ?", (utente_id,)).fetchone()["n"]
    conn.close()

    chiuse = [r for r in righe if e_concluso(r["data_ora"])]
    serate = len(chiuse)
    organizzate = sum(1 for r in chiuse if r["organizzatore_id"] == utente_id)
    partecipate = serate - organizzate
    punti = partecipate * 10 + organizzate * 25 + int(n_val) * 5

    badge = []
    if serate >= 5 and int(n_ass) == 0:
        badge.append({"nome": "Affidabile", "classe": "tablerplus", "icona": "🟢"})
    if serate < 1:
        badge.append({"nome": "Ospite", "classe": "ospite", "icona": "⚪"})
    if serate >= 5:
        badge.append({"nome": "Convitato", "classe": "tablerplus", "icona": "🔵"})
    elif serate >= 1:
        badge.append({"nome": "Commensale", "classe": "tabler", "icona": "🟠"})
    if organizzate >= 3:
        badge.append({"nome": "Simposiarca", "classe": "manager", "icona": "🟣"})
    if serate >= 15 and organizzate >= 5:
        badge.append({"nome": "Eroe", "classe": "eroe", "icona": "🔱"})
    if serate >= 30 and organizzate >= 10 and int(n_ass) == 0:
        badge.append({"nome": "Semidivinità", "classe": "eroe", "icona": "🌟"})

    prossimi = []
    if serate < 1:
        prossimi.append("Partecipa alla tua prima serata per ottenere il grado di Commensale")
    elif serate < 5:
        prossimi.append(f"Ancora {5 - serate} serate per il grado di Convitato")
    if organizzate < 3:
        prossimi.append(f"Ancora {3 - organizzate} serate organizzate per il grado di Simposiarca")
    if serate >= 5 and not (serate >= 15 and organizzate >= 5):
        prossimi.append(f"Per il grado di Eroe servono ancora {max(0, 15 - serate)} serate e {max(0, 5 - organizzate)} serate organizzate")

    if serate >= 15 and organizzate >= 5 and not (serate >= 30 and organizzate >= 10 and int(n_ass) == 0):
        prossimi.append(f"Per il grado di Semidivinità servono 30 serate, 10 organizzate e nessuna assenza (ora {serate} serate, {organizzate} organizzate)")

    principale = badge[-1] if badge else None
    return {
        "punti": punti,
        "serate": serate,
        "organizzate": organizzate,
        "assenze": int(n_ass),
        "badge": badge,
        "badge_principale": principale,
        "prossimi_badge": prossimi,
    }


def admin_email():
    return os.environ.get("ADMIN_EMAIL", "").strip().lower()


def pagamento_attivo(conn):
    r = esegui(conn, "SELECT valore FROM impostazioni WHERE chiave = ?", ("premium_a_pagamento",)).fetchone()
    return bool(r and r["valore"] == "1")


def e_admin(conn, uid):
    if not uid or not admin_email():
        return False
    u = esegui(conn, "SELECT email FROM utenti WHERE id = ?", (uid,)).fetchone()
    return bool(u and (u["email"] or "").strip().lower() == admin_email())


def e_premium(conn, uid):
    if not uid:
        return False
    if not pagamento_attivo(conn):
        return True
    u = esegui(conn, "SELECT premium, premium_fino FROM utenti WHERE id = ?", (uid,)).fetchone()
    if u and u["premium"]:
        return True
    if u and u["premium_fino"] and u["premium_fino"] > adesso_it().isoformat():
        return True
    return e_admin(conn, uid)


@app.context_processor
def premium_ctx():
    uid = session.get("utente_id")
    if not uid:
        return {"sono_premium": False, "sono_admin": False}
    conn = get_db()
    r = {"sono_premium": e_premium(conn, uid), "sono_admin": e_admin(conn, uid)}
    conn.close()
    return r


@app.before_request
def riserva_esclusivi():
    if request.endpoint not in ("dettaglio_tavolo", "iscriviti"):
        return None
    try:
        conn = get_db()
        r = esegui(conn, "SELECT esclusivo FROM tavoli WHERE id = ?",
                   ((request.view_args or {}).get("tavolo_id"),)).fetchone()
        ok = (not r) or (not r["esclusivo"]) or e_premium(conn, session.get("utente_id"))
        conn.close()
    except Exception:
        return None
    if not ok:
        flash("Questo banchetto degli dei è riservato agli utenti Premium.")
        return redirect(url_for("pagina_premium"))
    return None


def utente_per_id(conn, utente_id):
    if not utente_id:
        return None
    return esegui(conn, "SELECT * FROM utenti WHERE id = ?", (utente_id,)).fetchone()


def e_iscritto(conn, tavolo_id, utente_id):
    riga = esegui(conn,
                  "SELECT 1 AS ok FROM iscrizioni WHERE tavolo_id = ? AND utente_id = ?",
                  (tavolo_id, utente_id)).fetchone()
    return riga is not None


@app.context_processor
def _carte_home():
    def iscritti_avatar(tid):
        try:
            _c = get_db()
            r = esegui(_c, "SELECT u.nome AS nome, u.foto_url AS foto_url FROM iscrizioni i JOIN utenti u ON u.id = i.utente_id WHERE i.tavolo_id = ? ORDER BY i.id ASC LIMIT 5", (tid,)).fetchall()
            _c.close()
            return [dict(x) for x in r]
        except Exception:
            return []

    def giorno_etichetta(d):
        try:
            g = str(d)[:10]
            oggi = adesso_it().replace(tzinfo=None).date()
            if g == oggi.isoformat():
                return "OGGI · " + str(d)[11:16]
            if g == (oggi + timedelta(days=1)).isoformat():
                return "DOMANI · " + str(d)[11:16]
        except Exception:
            pass
        return ""
    return {"iscritti_avatar": iscritti_avatar, "giorno_etichetta": giorno_etichetta}


@app.context_processor
def _carosello_locali():
    def locali_carosello():
        try:
            _c = get_db()
            righe = esegui(_c, """
                SELECT l.nome AS nome, t.citta AS citta, t.lat AS lat, t.lng AS lng, t.foto_url AS foto
                FROM tavoli t JOIN locali l ON l.id = t.locale_id
                WHERE COALESCE(t.a_casa, 0) = 0
                ORDER BY t.data_ora DESC
                LIMIT 300
            """).fetchall()
            _c.close()
        except Exception:
            return []
        gruppi = {}
        for r in righe:
            g = gruppi.setdefault(r["nome"], {"nome": r["nome"], "citta": r["citta"] or "", "lat": r["lat"] or None,
                                              "lng": r["lng"] or None, "foto": r["foto"] or "", "n": 0})
            g["n"] += 1
            if not g["foto"] and r["foto"]:
                g["foto"] = r["foto"]
        return sorted(gruppi.values(), key=lambda g: -g["n"])[:10]
    return {"locali_carosello": locali_carosello}


@app.route("/")
def home():
    if "utente_id" not in session and not request.args:
        return redirect(url_for("benvenuto"))
    q = request.args.get("q", "").strip()
    citta = request.args.get("citta", "").strip()
    solo_eta = request.args.get("eta") == "1"
    solo_confermati = request.args.get("confermati") == "1"
    fasce_valide = {f[0] for f in FASCE}
    fasce_sel = [f for f in request.args.getlist("fascia") if f in fasce_valide]
    tip_sel = request.args.get("tipologia", "")

    conn = get_db()
    tavoli = esegui(conn, """
        SELECT t.id, t.tema, t.data_ora, t.obiettivo, t.posti_totali, t.citta, t.foto_url,
               t.min_partecipanti, t.eta_min, t.eta_max, t.organizzatore_id, t.lat, t.lng, t.esclusivo, t.su_richiesta, t.tipologia, t.cerchio_id,
               t.mood, t.a_casa,
               l.nome AS locale_nome,
               u.nome AS organizzatore_nome,
               u.foto_url AS organizzatore_foto,
               (SELECT COUNT(*) FROM iscrizioni i WHERE i.tavolo_id = t.id) AS iscritti,
               (SELECT COUNT(*) FROM iscrizioni i WHERE i.tavolo_id = t.id AND i.utente_id = ?) AS gia_iscritto,
               (SELECT COUNT(*) FROM valutazioni_locale v WHERE v.locale_id = t.locale_id) AS voti_locale,
               (SELECT COALESCE(SUM(v.voto), 0) FROM valutazioni_locale v WHERE v.locale_id = t.locale_id) AS voti_pos
        FROM tavoli t
        LEFT JOIN locali l ON t.locale_id = l.id
        LEFT JOIN utenti u ON t.organizzatore_id = u.id
        WHERE (LOWER(t.tema) LIKE LOWER(?)
               OR LOWER(COALESCE(l.nome, '')) LIKE LOWER(?)
               OR LOWER(COALESCE(t.obiettivo, '')) LIKE LOWER(?)
               OR LOWER(COALESCE(t.descrizione, '')) LIKE LOWER(?))
          AND LOWER(COALESCE(t.citta, '')) LIKE LOWER(?)
        ORDER BY t.data_ora ASC
    """, (session.get("utente_id", 0), f"%{q}%", f"%{q}%", f"%{q}%", f"%{q}%", f"%{citta}%")).fetchall()

    io = utente_per_id(conn, session.get("utente_id"))
    mia_eta = eta_da(io["data_nascita"]) if io else None
    conn.close()

    if solo_eta and mia_eta is not None:
        tavoli = [t for t in tavoli
                  if (t["eta_min"] is None or mia_eta >= t["eta_min"])
                  and (t["eta_max"] is None or mia_eta <= t["eta_max"])]
    if solo_confermati:
        tavoli = [t for t in tavoli if t["min_partecipanti"] and t["iscritti"] >= t["min_partecipanti"]]
    oscurati = utenti_oscurati()
    if oscurati:
        tavoli = [t for t in tavoli if t["organizzatore_id"] not in oscurati]
    conn_p = get_db()
    premium_ok = e_premium(conn_p, session.get("utente_id"))
    conn_p.close()
    if not premium_ok:
        tavoli = [t for t in tavoli if not t["esclusivo"]]
    if fasce_sel:
        tavoli = [t for t in tavoli if fascia_di(t["data_ora"]) in fasce_sel]
    if tip_sel in TIPOLOGIE_PER_SLUG:
        tavoli = [t for t in tavoli if t["tipologia"] == tip_sel]
    _giorno = request.args.get("giorno", "")
    _dal = request.args.get("dal", "").strip()
    _al = request.args.get("al", "").strip()
    _oggi = adesso_it().replace(tzinfo=None).date()
    if _giorno == "oggi":
        _dal = _al = _oggi.isoformat()
    elif _giorno == "domani":
        _dal = _al = (_oggi + timedelta(days=1)).isoformat()
    for _nome in ("_dal", "_al"):
        _val = locals()[_nome]
        try:
            date.fromisoformat(_val)
        except ValueError:
            if _nome == "_dal":
                _dal = ""
            else:
                _al = ""
    if _dal:
        tavoli = [t for t in tavoli if t["data_ora"] and str(t["data_ora"])[:10] >= _dal]
    if _al:
        tavoli = [t for t in tavoli if t["data_ora"] and str(t["data_ora"])[:10] <= _al]

    if request.args.get("lastminute") == "1":
        _ora = adesso_it().replace(tzinfo=None)
        _da = _ora.isoformat(timespec="minutes")
        _a = (_ora + timedelta(hours=48)).isoformat(timespec="minutes")
        tavoli = [t for t in tavoli if t["data_ora"] and _da <= str(t["data_ora"]) <= _a]
    if request.args.get("salvati") == "1" and session.get("utente_id"):
        _cs = get_db()
        _salvati = {r["tavolo_id"] for r in esegui(_cs, "SELECT tavolo_id FROM preferiti WHERE utente_id = ?",
                                                    (session["utente_id"],)).fetchall()}
        _cs.close()
        tavoli = [t for t in tavoli if t["id"] in _salvati]

    _luogo = request.args.get("luogo", "")
    if _luogo == "casa":
        tavoli = [t for t in tavoli if t["a_casa"]]
    elif _luogo == "locale":
        tavoli = [t for t in tavoli if not t["a_casa"]]
    _mood_sel = [m for m in request.args.getlist("mood") if m in MOOD_PER_CHIAVE]
    if _mood_sel:
        tavoli = [t for t in tavoli if t["mood"] in _mood_sel]
    _ed = request.args.get("eta_da", "").strip()
    _ea = request.args.get("eta_a", "").strip()
    if _ed.isdigit() or _ea.isdigit():
        _da = int(_ed) if _ed.isdigit() else 0
        _a = int(_ea) if _ea.isdigit() else 120
        tavoli = [t for t in tavoli
                  if (t["eta_min"] if t["eta_min"] is not None else 0) <= _a
                  and (t["eta_max"] if t["eta_max"] is not None else 120) >= _da]
    if request.args.get("liberi") == "1":
        tavoli = [t for t in tavoli if t["iscritti"] < t["posti_totali"]]
    if request.args.get("seguiti") == "1" and session.get("utente_id"):
        _cg = get_db()
        _seg = {r["host_id"] for r in esegui(_cg, "SELECT host_id FROM host_seguiti WHERE utente_id = ?",
                                              (session["utente_id"],)).fetchall()}
        _cg.close()
        tavoli = [t for t in tavoli if t["organizzatore_id"] in _seg]
    if request.args.get("nuovi") == "1":
        _cn = get_db()
        _num = {r["organizzatore_id"]: r["n"] for r in esegui(
            _cn, "SELECT organizzatore_id, COUNT(*) AS n FROM tavoli GROUP BY organizzatore_id").fetchall()}
        _cn.close()
        tavoli = [t for t in tavoli if int(_num.get(t["organizzatore_id"], 0)) <= 1]

    tavoli = [dict(t) for t in tavoli]
    miei_int = set_interessi((io["interessi"] if io else "") or "")
    for t in tavoli:
        ti = interessi_tavolo(t.get("tipologia"), t.get("tema"))
        t["in_comune"] = len(miei_int & set_interessi(", ".join(ti))) if ti and miei_int else 0
    for t in tavoli:
        t["affinita"] = 0
    _uid_a = session.get("utente_id")
    if _uid_a and tavoli:
        try:
            _ca = get_db()
            _marc = ",".join("?" * len(tavoli))
            _org = {r["id"]: r["organizzatore_id"] for r in esegui(
                _ca, "SELECT id, organizzatore_id FROM tavoli WHERE id IN (%s)" % _marc,
                tuple(t["id"] for t in tavoli)).fetchall()}
            _voti = {r["a_utente"]: float(r["m"]) for r in esegui(
                _ca, "SELECT a_utente, AVG(punteggio) AS m FROM compatibilita WHERE da_utente = ? GROUP BY a_utente",
                (_uid_a,)).fetchall()}
            _ca.close()
            for t in tavoli:
                m = _voti.get(_org.get(t["id"]))
                if m is not None:
                    t["affinita"] = 1 if m >= 4 else (-1 if m <= 2 else 0)
        except Exception:
            pass
    if request.args.get("suggeriti") == "1":
        tavoli.sort(key=lambda t: (-t["affinita"], -t["in_comune"], t["data_ora"] or ""))
    pos = pos_da_cookie()
    if pos:
        tavoli = [dict(t) for t in tavoli]
        for t in tavoli:
            if t["lat"] and t["lng"]:
                t["km"] = round(distanza_km(pos[0], pos[1], t["lat"], t["lng"]), 1)
            else:
                t["km"] = None
        raggio = request.args.get("raggio", "")
        if raggio.isdigit() and 5 <= int(raggio) < 150:
            tavoli = [t for t in tavoli if t["km"] is not None and t["km"] <= int(raggio)]
        if request.args.get("vicini") == "1":
            tavoli.sort(key=lambda t: (t["km"] is None, t["km"] or 0))
    _ev_ids = set()
    try:
        _ce = get_db()
        _ev_ids = {r["id"] for r in esegui(_ce, "SELECT id FROM tavoli WHERE in_evidenza_fino > ?",
                                           (adesso_it().replace(tzinfo=None).isoformat(timespec="minutes"),)).fetchall()}
        _ce.close()
    except Exception:
        pass
    for t in tavoli:
        t["evidenza"] = t["id"] in _ev_ids
    if request.args.get("suggeriti") != "1" and request.args.get("vicini") != "1":
        tavoli.sort(key=lambda t: 0 if t["evidenza"] else 1)
    if request.args.get("json") == "1":
        elenco = [dict(t) for t in tavoli]
        conn2 = get_db()
        tentati = 0
        for t in elenco:
            if t["lat"] is None and tentati < 4:
                tentati += 1
                la, ln = geocodifica(t["locale_nome"] or "", t["citta"] or "")
                t["lat"], t["lng"] = (la, ln) if la is not None else (0.0, 0.0)
                esegui(conn2, "UPDATE tavoli SET lat = ?, lng = ? WHERE id = ?", (t["lat"], t["lng"], t["id"]))
        conn2.commit()
        conn2.close()
        return jsonify([{
            "id": t["id"],
            "tema": t["tema"],
            "locale": t["locale_nome"] or "",
            "citta": t["citta"] or "",
            "data": data_it(t["data_ora"]),
            "iscritti": t["iscritti"],
            "posti": t["posti_totali"],
            "confermato": bool(t["min_partecipanti"] and t["iscritti"] >= t["min_partecipanti"]),
            "lat": t["lat"],
            "lng": t["lng"],
            "url": url_for("dettaglio_tavolo", tavolo_id=t["id"]),
        } for t in elenco if t["lat"] and t["lng"]])

    return render_template("home.html", tavoli=tavoli, q=q, citta=citta,
                           solo_eta=solo_eta, solo_confermati=solo_confermati,
                           fasce=FASCE, fasce_sel=fasce_sel)


_TIPI_FERMI_IN_PAUSA = {"nuovo_tavolo", "locale_seguito", "host_seguito", "amico_tavolo", "pochi_posti", "match", "ci_manchi"}


def notifica(conn, utente_id, tipo, titolo, testo, link, da_utente=None):
    if tipo in _TIPI_FERMI_IN_PAUSA:
        _p = esegui(conn, "SELECT in_pausa FROM utenti WHERE id = ?", (utente_id,)).fetchone()
        if _p and _p["in_pausa"]:
            return
    esegui(conn, """
        INSERT INTO notifiche (utente_id, tipo, titolo, testo, link, da_utente, creato_il, letta)
        VALUES (?, ?, ?, ?, ?, ?, ?, 0)
    """, (utente_id, tipo, titolo, testo, link, da_utente, datetime.now().isoformat()))
    _invia_push(conn, utente_id, titolo, testo, link)


@app.route("/notifiche")
@login_richiesto
def notifiche():
    uid = session["utente_id"]
    conn = get_db()
    righe = esegui(conn, """
        SELECT n.id, n.titolo, n.testo, n.creato_il, n.letta, n.da_utente,
               u.nome AS da_nome, u.foto_url AS da_foto
        FROM notifiche n
        LEFT JOIN utenti u ON u.id = n.da_utente
        WHERE n.utente_id = ?
        ORDER BY n.id DESC
        LIMIT 100
    """, (uid,)).fetchall()
    io = utente_per_id(conn, uid)
    conn.close()
    attive = io["notif_tavoli"] in (None, 1)
    return render_template("notifiche.html", notifiche=righe, attive=attive)


@app.route("/notifiche/<int:notifica_id>/apri")
@login_richiesto
def apri_notifica(notifica_id):
    conn = get_db()
    n = esegui(conn, "SELECT link FROM notifiche WHERE id = ? AND utente_id = ?",
               (notifica_id, session["utente_id"])).fetchone()
    if not n:
        conn.close()
        abort(404)
    esegui(conn, "UPDATE notifiche SET letta = 1 WHERE id = ?", (notifica_id,))
    conn.commit()
    conn.close()
    return redirect(n["link"] or url_for("notifiche"))


@app.route("/notifiche/lette", methods=["POST"])
@login_richiesto
def notifiche_lette():
    conn = get_db()
    esegui(conn, "UPDATE notifiche SET letta = 1 WHERE utente_id = ?", (session["utente_id"],))
    conn.commit()
    conn.close()
    return redirect(url_for("notifiche"))


@app.route("/notifiche/preferenze", methods=["POST"])
@login_richiesto
def notifiche_preferenze():
    valore = 1 if request.form.get("notif_tavoli") == "1" else 0
    conn = get_db()
    esegui(conn, "UPDATE utenti SET notif_tavoli = ? WHERE id = ?", (valore, session["utente_id"]))
    conn.commit()
    conn.close()
    flash("Preferenze salvate.")
    return redirect(url_for("notifiche"))


@app.route("/mappa")
def mappa():
    fasce_valide = {f[0] for f in FASCE}
    return render_template(
        "mappa.html",
        q=request.args.get("q", "").strip(),
        citta=request.args.get("citta", "").strip(),
        solo_eta=request.args.get("eta") == "1",
        solo_confermati=request.args.get("confermati") == "1",
        fasce=FASCE,
        fasce_sel=[f for f in request.args.getlist("fascia") if f in fasce_valide],
    )


def pulisci_testo(valore):
    import re
    return re.sub(r"[^\w\s'’-]", "", valore or "").strip()[:60]


TIPI_LOCALE = [
    ("", "Tutti i tipi", "restaurant|pub|bar|cafe|fast_food"),
    ("ristorante", "Ristoranti e pizzerie", "restaurant|fast_food"),
    ("pub", "Pub e birrerie", "pub"),
    ("bar", "Bar e caffè", "bar|cafe"),
]


ENDPOINT_OVERPASS = (
    "https://overpass-api.de/api/interpreter",
    "https://overpass.kumi.systems/api/interpreter",
    "https://overpass.private.coffee/api/interpreter",
)


def chiama_overpass(query, tempo=18):
    import json
    import urllib.parse
    import urllib.request
    from concurrent.futures import ThreadPoolExecutor, as_completed
    dati = urllib.parse.urlencode({"data": query}).encode()

    def uno(url):
        richiesta = urllib.request.Request(
            url, data=dati, headers={"User-Agent": "Symposium/1.0 (social eating app)"})
        with urllib.request.urlopen(richiesta, timeout=tempo) as r:
            risposta = json.loads(r.read().decode())
        if not isinstance(risposta, dict):
            raise ValueError("risposta non valida")
        if not risposta.get("elements") and risposta.get("remark"):
            raise RuntimeError("server sovraccarico")
        return risposta

    ultimo = "nessuna risposta"
    vuota = None
    ex = ThreadPoolExecutor(len(ENDPOINT_OVERPASS))
    futuri = {ex.submit(uno, u): u for u in ENDPOINT_OVERPASS}
    try:
        for f in as_completed(futuri, timeout=tempo):
            try:
                risposta = f.result()
            except Exception as e:
                ultimo = type(e).__name__ + " da " + str(urllib.parse.urlparse(futuri[f]).hostname)
                continue
            if risposta.get("elements"):
                return risposta, None
            if vuota is None:
                vuota = risposta
    except Exception:
        ultimo = "tempo scaduto"
    finally:
        ex.shutdown(wait=False)
    if vuota is not None:
        return vuota, None
    return None, ultimo


def geocodifica_citta(citta):
    import json
    import urllib.parse
    import urllib.request
    try:
        url = "https://nominatim.openstreetmap.org/search?" + urllib.parse.urlencode(
            {"q": citta + ", Italia", "format": "json", "limit": 1, "countrycodes": "it"})
        richiesta = urllib.request.Request(url, headers={"User-Agent": "Symposium/1.0 (social eating app)"})
        with urllib.request.urlopen(richiesta, timeout=6) as r:
            dati = json.loads(r.read().decode())
        sud, nord, ovest, est = dati[0]["boundingbox"]
        return sud + "," + ovest + "," + nord + "," + est
    except Exception:
        return None


_CACHE_LOCALI = {}
_CACHE_CENTRI = {}
_URL_TESTO = "https://places.googleapis.com/v1/places:searchText"
_CAMPI_GOOGLE = ("places.displayName,places.formattedAddress,places.location,"
                 "places.types,places.primaryTypeDisplayName")


def _via_civico(indirizzo):
    import re
    parti = [x.strip() for x in indirizzo.split(",")]
    via = parti[0] if parti else ""
    if len(parti) > 1 and re.match(r"^\d+[A-Za-z]?(/\w+)?$", parti[1]):
        via += " " + parti[1]
    return via


def _comune_da_indirizzo(indirizzo):
    import re
    for parte in [x.strip() for x in indirizzo.split(",")][1:]:
        m = re.match(r"^\d{5}\s+(.+?)(\s+[A-Z]{2})?$", parte)
        if m:
            return m.group(1)
    return ""


def _tipi_google(tipo):
    return {"ristorante": ["restaurant"], "pub": ["pub"], "bar": ["bar", "cafe"]}.get(
        tipo, ["restaurant", "bar", "pub", "cafe"])


def _luoghi_google(d):
    nomi_tipo = {"pizza_restaurant": "Pizzeria", "restaurant": "Ristorante", "pub": "Pub", "bar": "Bar",
                 "cafe": "Caffè", "fast_food_restaurant": "Fast food"}
    risultati = []
    for p in (d or {}).get("places") or []:
        nome_l = (p.get("displayName") or {}).get("text")
        pos = p.get("location") or {}
        if not nome_l or pos.get("latitude") is None or pos.get("longitude") is None:
            continue
        ind = p.get("formattedAddress") or ""
        tipo_l = next((nomi_tipo[t] for t in (p.get("types") or []) if t in nomi_tipo),
                      (p.get("primaryTypeDisplayName") or {}).get("text", ""))
        risultati.append({
            "nome": nome_l,
            "indirizzo": _via_civico(ind),
            "comune": _comune_da_indirizzo(ind),
            "tipo": tipo_l,
            "lat": round(float(pos["latitude"]), 6),
            "lng": round(float(pos["longitude"]), 6),
        })
    return risultati


def _google_consentito():
    conn = get_db()
    try:
        return _google_conta(conn)
    finally:
        conn.close()


def centro_citta(citta):
    chiave = citta.lower()
    if chiave in _CACHE_CENTRI:
        return _CACHE_CENTRI[chiave]
    if not _google_consentito():
        return None
    d = _google_json("POST", _URL_TESTO, {"textQuery": citta + ", Italia", "languageCode": "it",
                                          "regionCode": "IT", "maxResultCount": 1}, "places.location")
    try:
        pos = d["places"][0]["location"]
        centro = (float(pos["latitude"]), float(pos["longitude"]))
    except Exception:
        return None
    _CACHE_CENTRI[chiave] = centro
    return centro


def locali_vicino(lat, lng, raggio, tipo):
    import time
    raggio = max(500, min(int(raggio), 20000))
    chiave = (round(lat, 2), round(lng, 2), raggio // 1000, tipo)
    voce = _CACHE_LOCALI.get(chiave)
    if voce and voce[0] > time.time():
        return voce[1]
    if not os.environ.get("GOOGLE_PLACES_KEY", "").strip() or not _google_consentito():
        return None
    d = _google_json(
        "POST", "https://places.googleapis.com/v1/places:searchNearby",
        {"includedTypes": _tipi_google(tipo), "maxResultCount": 20, "languageCode": "it",
         "rankPreference": "POPULARITY",
         "locationRestriction": {"circle": {"center": {"latitude": lat, "longitude": lng},
                                            "radius": float(raggio)}}},
        _CAMPI_GOOGLE)
    risultati = _luoghi_google(d)
    if not risultati:
        return None
    _CACHE_LOCALI[chiave] = (time.time() + 21600, risultati)
    return risultati


def cerca_locali_google(nome, citta, tipo):
    import time
    if not os.environ.get("GOOGLE_PLACES_KEY", "").strip():
        return None
    if not nome:
        centro = centro_citta(citta)
        if not centro:
            return None
        return locali_vicino(centro[0], centro[1], 10000, tipo)
    chiave = (nome.lower(), citta.lower(), tipo)
    voce = _CACHE_LOCALI.get(chiave)
    if voce and voce[0] > time.time():
        return voce[1]
    if not _google_consentito():
        return None
    d = _google_json("POST", _URL_TESTO, {"textQuery": nome + " " + citta, "languageCode": "it",
                                          "regionCode": "IT", "maxResultCount": 20}, _CAMPI_GOOGLE)
    risultati = _luoghi_google(d)
    if not risultati:
        return None
    _CACHE_LOCALI[chiave] = (time.time() + 21600, risultati)
    return risultati


def cerca_locali(nome, citta, tipo):
    trovati = cerca_locali_google(nome, citta, tipo)
    if trovati:
        return trovati, None
    amenity = next((t[2] for t in TIPI_LOCALE if t[0] == tipo), TIPI_LOCALE[0][2])
    filtro_nome = '["name"~"' + nome + '",i]' if nome else '["name"]'

    def costruisci(livello):
        return (
            "[out:json][timeout:15];"
            'area["name"~"^' + citta + '$",i]["boundary"="administrative"]' + livello + "->.a;"
            'nwr["amenity"~"^(' + amenity + ')$"]' + filtro_nome + "(area.a);"
            "out center 80;"
        )

    import time
    inizio = time.time()
    risposta, errore = None, None
    box = geocodifica_citta(citta)
    if box:
        risposta, errore = chiama_overpass(
            "[out:json][timeout:15];"
            'nwr["amenity"~"^(' + amenity + ')$"]' + filtro_nome + "(" + box + ");"
            "out center 80;", 12)
    for livello in (() if (risposta and risposta.get("elements")) else ('["admin_level"="8"]', "")):
        resto = 25 - (time.time() - inizio)
        if resto < 6:
            break
        risposta, errore = chiama_overpass(costruisci(livello), resto)
        if risposta is None or risposta.get("elements"):
            break

    if risposta is None:
        return [], "Il servizio di ricerca non risponde (" + str(errore) + "). Riprova tra poco."

    visti = set()
    risultati = []
    for el in risposta.get("elements", []):
        tag = el.get("tags", {})
        nome_l = tag.get("name")
        lat = el.get("lat") or (el.get("center") or {}).get("lat")
        lng = el.get("lon") or (el.get("center") or {}).get("lon")
        if not nome_l or lat is None or lng is None:
            continue
        indirizzo = " ".join(x for x in (tag.get("addr:street"), tag.get("addr:housenumber")) if x)
        chiave = (nome_l.lower(), indirizzo.lower())
        if chiave in visti:
            continue
        visti.add(chiave)
        risultati.append({
            "nome": nome_l,
            "indirizzo": indirizzo,
            "tipo": {"restaurant": "Ristorante", "pub": "Pub", "bar": "Bar", "cafe": "Caffè",
                     "fast_food": "Fast food"}.get(tag.get("amenity"), ""),
            "lat": round(float(lat), 6),
            "lng": round(float(lng), 6),
        })
    risultati.sort(key=lambda x: x["nome"].lower())
    if not risultati:
        return [], "Nessun locale trovato a " + citta + ": prova a togliere il nome del locale o a cambiare il tipo."
    return risultati, None


@app.route("/locali.json")
def locali_json():
    try:
        lat = float(request.args.get("lat", ""))
        lng = float(request.args.get("lng", ""))
    except ValueError:
        lat = lng = None
    if lat is not None:
        if not (-90 <= lat <= 90 and -180 <= lng <= 180):
            return jsonify([])
        try:
            raggio = int(float(request.args.get("raggio", "5000")))
        except ValueError:
            raggio = 5000
        return jsonify(locali_vicino(lat, lng, raggio, "") or [])
    citta = pulisci_testo(request.args.get("citta", ""))
    if not citta:
        return jsonify([])
    risultati, _errore = cerca_locali("", citta, "")
    return jsonify(risultati)


@app.route("/locali")
def locali():
    nome = pulisci_testo(request.args.get("nome", ""))
    citta = pulisci_testo(request.args.get("citta", ""))
    tipo = request.args.get("tipo", "")
    risultati, errore = [], None
    if citta:
        risultati, errore = cerca_locali(nome, citta, tipo)
    elif nome:
        errore = "Indica anche la città in cui cercare."
    con_banchetti = {}
    try:
        conn = get_db()
        righe = esegui(conn, """
            SELECT t.id, t.tema, t.data_ora, l.nome AS locale_nome
            FROM tavoli t JOIN locali l ON l.id = t.locale_id
            WHERE t.data_ora >= ? AND COALESCE(t.a_casa, 0) = 0
            ORDER BY t.data_ora ASC
        """, (adesso_it().replace(tzinfo=None).isoformat(timespec="minutes"),)).fetchall()
        conn.close()
        for x in righe:
            con_banchetti.setdefault((x["locale_nome"] or "").strip().lower(), []).append(
                {"id": x["id"], "tema": x["tema"], "data_ora": x["data_ora"]})
    except Exception:
        con_banchetti = {}
    return render_template("locali.html", nome=nome, citta=citta, tipo=tipo,
                           tipi=TIPI_LOCALE, risultati=risultati, errore=errore, con_banchetti=con_banchetti)


@app.route("/tavolo/<int:tavolo_id>/preferito", methods=["POST"])
@login_richiesto
def preferito(tavolo_id):
    uid = session["utente_id"]
    conn = get_db()
    if not esegui(conn, "SELECT 1 AS ok FROM tavoli WHERE id = ?", (tavolo_id,)).fetchone():
        conn.close()
        abort(404)
    r = esegui(conn, "SELECT id FROM preferiti WHERE tavolo_id = ? AND utente_id = ?", (tavolo_id, uid)).fetchone()
    if r:
        esegui(conn, "DELETE FROM preferiti WHERE id = ?", (r["id"],))
    else:
        esegui(conn, "INSERT INTO preferiti (tavolo_id, utente_id) VALUES (?, ?)", (tavolo_id, uid))
    conn.commit()
    conn.close()
    return redirect(request.referrer or url_for("dettaglio_tavolo", tavolo_id=tavolo_id))


@app.route("/locale/<int:locale_id>/segui", methods=["POST"])
@login_richiesto
def segui_locale(locale_id):
    uid = session["utente_id"]
    conn = get_db()
    if not esegui(conn, "SELECT 1 AS ok FROM locali WHERE id = ?", (locale_id,)).fetchone():
        conn.close()
        abort(404)
    r = esegui(conn, "SELECT id FROM locali_seguiti WHERE locale_id = ? AND utente_id = ?", (locale_id, uid)).fetchone()
    if r:
        esegui(conn, "DELETE FROM locali_seguiti WHERE id = ?", (r["id"],))
        flash("Non segui più questo locale.")
    else:
        esegui(conn, "INSERT INTO locali_seguiti (locale_id, utente_id) VALUES (?, ?)", (locale_id, uid))
        flash("Ora segui questo locale: ti avviseremo quando qualcuno crea un banchetto lì.")
    conn.commit()
    conn.close()
    return redirect(request.referrer or url_for("home"))


@app.route("/preferiti")
@login_richiesto
def preferiti():
    uid = session["utente_id"]
    conn = get_db()
    tavoli = esegui(conn, """
        SELECT t.id, t.tema, t.data_ora, t.posti_totali, t.citta, l.nome AS locale_nome,
               (SELECT COUNT(*) FROM iscrizioni x WHERE x.tavolo_id = t.id) AS iscritti
        FROM tavoli t
        JOIN preferiti p ON p.tavolo_id = t.id AND p.utente_id = ?
        LEFT JOIN locali l ON l.id = t.locale_id
        ORDER BY t.data_ora ASC
    """, (uid,)).fetchall()
    seguiti = esegui(conn, """
        SELECT l.id, l.nome
        FROM locali_seguiti s
        JOIN locali l ON l.id = s.locale_id
        WHERE s.utente_id = ?
        ORDER BY l.nome ASC
    """, (uid,)).fetchall()
    conn.close()
    return render_template("preferiti.html", tavoli=tavoli, seguiti=seguiti)


@app.route("/utente/<int:altro_id>/amico", methods=["POST"])
@login_richiesto
def amico(altro_id):
    uid = session["utente_id"]
    if altro_id == uid:
        abort(400)
    conn = get_db()
    if not utente_per_id(conn, altro_id):
        conn.close()
        abort(404)
    if altro_id in relazioni_bloccate(conn, uid):
        conn.close()
        flash("Non puoi aggiungere questo utente.")
        return redirect(url_for("profilo_utente", utente_id=altro_id))
    r = esegui(conn, "SELECT id FROM amici WHERE utente_id = ? AND amico_id = ?", (uid, altro_id)).fetchone()
    if r:
        esegui(conn, "DELETE FROM amici WHERE id = ?", (r["id"],))
        flash("Utente rimosso dagli amici.")
    else:
        esegui(conn, "INSERT INTO amici (utente_id, amico_id) VALUES (?, ?)", (uid, altro_id))
        notifica(conn, altro_id, "amico", session.get("utente_nome") or "Nuovo amico",
                 "ti ha aggiunto agli amici", url_for("profilo_utente", utente_id=uid), uid)
        flash("Utente aggiunto agli amici.")
    conn.commit()
    conn.close()
    return redirect(url_for("incontrati") if request.form.get("ritorno") == "incontrati" else url_for("profilo_utente", utente_id=altro_id))


@app.route("/utente/<int:altro_id>/blocca", methods=["POST"])
@login_richiesto
def blocca(altro_id):
    uid = session["utente_id"]
    if altro_id == uid:
        abort(400)
    conn = get_db()
    if not utente_per_id(conn, altro_id):
        conn.close()
        abort(404)
    r = esegui(conn, "SELECT id FROM bloccati WHERE utente_id = ? AND bloccato_id = ?", (uid, altro_id)).fetchone()
    if r:
        esegui(conn, "DELETE FROM bloccati WHERE id = ?", (r["id"],))
        flash("Utente sbloccato.")
    else:
        esegui(conn, "INSERT INTO bloccati (utente_id, bloccato_id) VALUES (?, ?)", (uid, altro_id))
        esegui(conn, "DELETE FROM amici WHERE (utente_id = ? AND amico_id = ?) OR (utente_id = ? AND amico_id = ?)",
               (uid, altro_id, altro_id, uid))
        esegui(conn, "DELETE FROM preferiti_utenti WHERE (utente_id = ? AND salvato_id = ?) OR (utente_id = ? AND salvato_id = ?)",
               (uid, altro_id, altro_id, uid))
        flash("Utente bloccato.")
    conn.commit()
    conn.close()
    return redirect(url_for("incontrati") if request.form.get("ritorno") == "incontrati" else url_for("profilo_utente", utente_id=altro_id))


@app.route("/utente/<int:altro_id>/segnala", methods=["POST"])
@login_richiesto
def segnala(altro_id):
    uid = session["utente_id"]
    motivo = request.form.get("motivo", "")
    if altro_id == uid or motivo not in MOTIVI_SEGNALAZIONE:
        abort(400)
    conn = get_db()
    if not utente_per_id(conn, altro_id):
        conn.close()
        abort(404)
    esegui(conn, "INSERT INTO segnalazioni (da_utente, utente_id, motivo, creato_il) VALUES (?, ?, ?, ?)",
           (uid, altro_id, motivo, datetime.now().isoformat()))
    conn.commit()
    conn.close()
    flash("Grazie, la segnalazione è stata inviata.")
    return redirect(url_for("profilo_utente", utente_id=altro_id))


@app.route("/amici")
@login_richiesto
def amici():
    uid = session["utente_id"]
    conn = get_db()
    lista = esegui(conn, """
        SELECT u.id, u.nome, u.foto_url, u.citta
        FROM amici a JOIN utenti u ON u.id = a.amico_id
        WHERE a.utente_id = ? ORDER BY u.nome ASC
    """, (uid,)).fetchall()
    bloccati = esegui(conn, """
        SELECT u.id, u.nome, u.foto_url, u.citta
        FROM bloccati b JOIN utenti u ON u.id = b.bloccato_id
        WHERE b.utente_id = ? ORDER BY u.nome ASC
    """, (uid,)).fetchall()
    conn.close()
    return render_template("amici.html", amici=lista, bloccati=bloccati)


@app.route("/amici/incontrati")
@login_richiesto
def incontrati():
    uid = session["utente_id"]
    conn = get_db()
    tavoli = esegui(conn, """
        SELECT t.id, t.tema, t.data_ora
        FROM tavoli t JOIN iscrizioni i ON i.tavolo_id = t.id AND i.utente_id = ?
        WHERE NOT EXISTS (SELECT 1 FROM assenze a WHERE a.tavolo_id = t.id AND a.utente_id = ?)
        ORDER BY t.data_ora DESC LIMIT 60
    """, (uid, uid)).fetchall()
    amici_ids = {r["amico_id"] for r in esegui(conn, "SELECT amico_id FROM amici WHERE utente_id = ?", (uid,)).fetchall()}
    bloccati_ids = {r["bloccato_id"] for r in esegui(conn, "SELECT bloccato_id FROM bloccati WHERE utente_id = ?", (uid,)).fetchall()}
    gruppi = []
    for t in tavoli:
        if not e_concluso(t["data_ora"]):
            continue
        altri = [dict(r) for r in altri_presenti(conn, t["id"], uid)]
        if altri:
            gruppi.append({"id": t["id"], "tema": t["tema"], "data": str(t["data_ora"])[:10], "altri": altri})
        if len(gruppi) >= 15:
            break
    conn.close()
    return render_template("incontrati.html", gruppi=gruppi, amici_ids=amici_ids, bloccati_ids=bloccati_ids)


@app.route("/premium")
def pagina_premium():
    conn = get_db()
    a_pagamento = pagamento_attivo(conn)
    conn.close()
    return render_template("premium.html", a_pagamento=a_pagamento)


@app.route("/admin")
@login_richiesto
def admin():
    conn = get_db()
    if not e_admin(conn, session["utente_id"]):
        conn.close()
        abort(403)
    a_pagamento = pagamento_attivo(conn)
    utenti = esegui(conn, "SELECT id, nome, email, premium FROM utenti ORDER BY id DESC LIMIT 200").fetchall()
    conn.close()
    return render_template("admin.html", a_pagamento=a_pagamento, utenti=utenti, stat=dati_dashboard(), extra=dati_extra())


@app.route("/admin/premium", methods=["POST"])
@login_richiesto
def admin_premium_toggle():
    conn = get_db()
    if not e_admin(conn, session["utente_id"]):
        conn.close()
        abort(403)
    nuovo = "0" if pagamento_attivo(conn) else "1"
    if esegui(conn, "SELECT chiave FROM impostazioni WHERE chiave = ?", ("premium_a_pagamento",)).fetchone():
        esegui(conn, "UPDATE impostazioni SET valore = ? WHERE chiave = ?", (nuovo, "premium_a_pagamento"))
    else:
        esegui(conn, "INSERT INTO impostazioni (chiave, valore) VALUES (?, ?)", ("premium_a_pagamento", nuovo))
    conn.commit()
    conn.close()
    flash("Premium ora è A PAGAMENTO." if nuovo == "1" else "Premium ora è GRATUITO per tutti.")
    return redirect(url_for("admin"))


@app.route("/admin/utente/<int:utente_target>/premium", methods=["POST"])
@login_richiesto
def admin_utente_premium(utente_target):
    conn = get_db()
    if not e_admin(conn, session["utente_id"]):
        conn.close()
        abort(403)
    r = esegui(conn, "SELECT premium FROM utenti WHERE id = ?", (utente_target,)).fetchone()
    if not r:
        conn.close()
        abort(404)
    esegui(conn, "UPDATE utenti SET premium = ? WHERE id = ?", (0 if r["premium"] else 1, utente_target))
    conn.commit()
    conn.close()
    return redirect(request.referrer or url_for("admin"))


def cancella_tavoli(conn, ids):
    for tid in ids:
        for tab in ("messaggi", "valutazioni_criteri", "compatibilita", "presenze",
                    "valutazioni_locale", "assenze", "preferiti", "richieste", "iscrizioni"):
            esegui(conn, f"DELETE FROM {tab} WHERE tavolo_id = ?", (tid,))
        esegui(conn, "DELETE FROM tavoli WHERE id = ?", (tid,))


@app.after_request
def piede(risposta):
    try:
        if (
            risposta.status_code != 200
            or risposta.mimetype != "text/html"
            or request.endpoint in (None, "static", "service_worker")
        ):
            return risposta
        html = (
            '<footer class="piede">'
            '<a href="/privacy">Privacy</a> · <a href="/termini">Termini</a> · <a href="/faq">FAQ</a>'
            "</footer>"
        )
        testo = risposta.get_data(as_text=True)
        if "</body>" in testo:
            risposta.set_data(testo.replace("</body>", html + "</body>", 1))
    except Exception:
        pass
    return risposta


def tema_scuro_di(conn, uid):
    r = esegui(conn, "SELECT tema_scuro FROM utenti WHERE id = ?", (uid,)).fetchone()
    return bool(r and r["tema_scuro"] and int(r["tema_scuro"]) == 1)


@app.after_request
def applica_tema_scuro(risposta):
    try:
        if (
            risposta.status_code != 200
            or risposta.mimetype != "text/html"
            or request.endpoint in (None, "static", "service_worker")
        ):
            return risposta
        uid = session.get("utente_id")
        if not uid:
            return risposta
        if "tema_scuro" not in session:
            _c = get_db()
            session["tema_scuro"] = 1 if tema_scuro_di(_c, uid) else 0
            _c.close()
        if session.get("tema_scuro") != 1:
            return risposta
        testo = risposta.get_data(as_text=True)
        if "<html" in testo and 'data-tema=' not in testo[:600]:
            risposta.set_data(testo.replace("<html", '<html data-tema="scuro"', 1))
    except Exception:
        pass
    return risposta


@app.route("/impostazioni/tema", methods=["POST"])
@login_richiesto
def imposta_tema():
    conn = get_db()
    uid = session["utente_id"]
    nuovo = 0 if tema_scuro_di(conn, uid) else 1
    esegui(conn, "UPDATE utenti SET tema_scuro = ? WHERE id = ?", (nuovo, uid))
    conn.commit()
    conn.close()
    session["tema_scuro"] = nuovo
    flash("Sfondo scuro attivato." if nuovo else "Sfondo scuro disattivato.")
    return redirect(url_for("impostazioni"))


@app.route("/impostazioni")
@login_richiesto
def impostazioni():
    conn = get_db()
    u = utente_per_id(conn, session["utente_id"])
    tema_scuro = tema_scuro_di(conn, session["utente_id"])
    conn.close()
    return render_template("impostazioni.html", u=u, tema_scuro=tema_scuro, in_pausa=bool(u["in_pausa"]))


@app.route("/impostazioni/pausa", methods=["POST"])
@login_richiesto
def pausa_profilo():
    conn = get_db()
    u = utente_per_id(conn, session["utente_id"])
    nuovo = 0 if u["in_pausa"] else 1
    esegui(conn, "UPDATE utenti SET in_pausa = ? WHERE id = ?", (nuovo, session["utente_id"]))
    conn.commit()
    conn.close()
    flash("Profilo in pausa: non compari più in Match, classifiche e inviti e non ricevi avvisi sui nuovi banchetti." if nuovo else "Bentornato! Il profilo è di nuovo attivo.")
    return redirect(url_for("impostazioni"))


@app.route("/impostazioni/password", methods=["POST"])
@login_richiesto
def cambia_password():
    attuale = request.form.get("attuale", "")
    nuova = request.form.get("nuova", "")
    conn = get_db()
    u = utente_per_id(conn, session["utente_id"])
    if not u or not u["password_hash"] or not check_password_hash(u["password_hash"], attuale):
        conn.close()
        flash("La password attuale non è corretta.")
        return redirect(url_for("impostazioni"))
    if len(nuova) < 6:
        conn.close()
        flash("La nuova password deve avere almeno 6 caratteri.")
        return redirect(url_for("impostazioni"))
    esegui(conn, "UPDATE utenti SET password_hash = ? WHERE id = ?",
           (generate_password_hash(nuova), session["utente_id"]))
    conn.commit()
    conn.close()
    flash("Password aggiornata.")
    return redirect(url_for("impostazioni"))


@app.route("/impostazioni/elimina", methods=["POST"])
@login_richiesto
def elimina_account():
    uid = session["utente_id"]
    conn = get_db()
    u = utente_per_id(conn, uid)
    if not u:
        conn.close()
        return redirect(url_for("impostazioni"))
    if u["password_hash"]:
        conferma_ok = check_password_hash(u["password_hash"], request.form.get("password", ""))
    else:
        conferma_ok = request.form.get("conferma", "").strip().upper() == "ELIMINA"
    if not conferma_ok:
        conn.close()
        flash("Conferma non corretta: l'account non è stato eliminato.")
        return redirect(url_for("impostazioni"))

    ids = [r["id"] for r in esegui(conn, "SELECT id FROM tavoli WHERE organizzatore_id = ?", (uid,)).fetchall()]
    cancella_tavoli(conn, ids)

    for sql in (
        "DELETE FROM messaggi WHERE utente_id = ?",
        "DELETE FROM valutazioni_criteri WHERE utente_id = ?",
        "DELETE FROM valutazioni_locale WHERE utente_id = ?",
        "DELETE FROM presenze WHERE segnalatore_id = ? OR utente_id = ?",
        "DELETE FROM compatibilita WHERE da_utente = ? OR a_utente = ?",
        "DELETE FROM assenze WHERE utente_id = ?",
        "DELETE FROM preferiti WHERE utente_id = ?",
        "DELETE FROM locali_seguiti WHERE utente_id = ?",
        "DELETE FROM amici WHERE utente_id = ? OR amico_id = ?",
        "DELETE FROM bloccati WHERE utente_id = ? OR bloccato_id = ?",
        "DELETE FROM segnalazioni WHERE da_utente = ? OR utente_id = ?",
        "DELETE FROM notifiche WHERE utente_id = ? OR da_utente = ?",
        "DELETE FROM richieste WHERE utente_id = ?",
        "DELETE FROM preferiti_utenti WHERE utente_id = ? OR salvato_id = ?",
        "DELETE FROM host_seguiti WHERE utente_id = ? OR host_id = ?",
        "DELETE FROM messaggi_privati WHERE da_utente = ? OR a_utente = ?",
        "DELETE FROM feedback_app WHERE utente_id = ?",
        "DELETE FROM reset_password WHERE utente_id = ?",
        "DELETE FROM iscrizioni WHERE utente_id = ?",
        "DELETE FROM utenti WHERE id = ?",
    ):
        esegui(conn, sql, (uid,) * sql.count("?"))
    conn.commit()
    conn.close()
    session.clear()
    flash("Il tuo account è stato eliminato.")
    return redirect(url_for("home"))


def pagina_info(nome):
    return render_template("info.html", pagina=nome, contatto=os.environ.get("CONTATTO_EMAIL", "").strip())


@app.route("/privacy")
def privacy():
    return pagina_info("privacy")


@app.route("/termini")
def termini():
    return pagina_info("termini")


@app.route("/eliminazione")
@app.route("/eliminazione-dati")
def eliminazione_dati():
    return pagina_info("eliminazione")


@app.route("/faq")
def faq():
    return pagina_info("faq")


@app.route("/sicurezza-minori")
def sicurezza_minori():
    return pagina_info("minori")


def _incassa_ingresso(conn, tavolo_id, uid):
    d = esegui(conn, "SELECT data_ora FROM tavoli WHERE id = ?", (tavolo_id,)).fetchone()
    costo = _costo_ingresso(uid, d["data_ora"] if d else None)
    if costo > 0:
        ok, _m = spendi_alx(conn, uid, costo, "ingresso")
        if not ok:
            return False, costo
        esegui(conn, "INSERT INTO quote_ingresso (tavolo_id, utente_id, importo, creato_il) VALUES (?, ?, ?, ?)",
               (tavolo_id, uid, costo, adesso_it().isoformat()))
    return True, costo


def promuovi_coda(conn, tavolo_id):
    t = esegui(conn, "SELECT tema, posti_totali, organizzatore_id, su_richiesta FROM tavoli WHERE id = ?",
               (tavolo_id,)).fetchone()
    if not t:
        return
    link = url_for("dettaglio_tavolo", tavolo_id=tavolo_id)
    while True:
        n = esegui(conn, "SELECT COUNT(*) AS n FROM iscrizioni WHERE tavolo_id = ?", (tavolo_id,)).fetchone()["n"]
        if n >= t["posti_totali"]:
            break
        r = esegui(conn, "SELECT id, utente_id FROM richieste WHERE tavolo_id = ? AND stato = ? ORDER BY id ASC LIMIT 1",
                   (tavolo_id, "coda")).fetchone()
        if not r:
            break
        if t["su_richiesta"]:
            esegui(conn, "UPDATE richieste SET stato = ? WHERE id = ?", ("attesa", r["id"]))
            notifica(conn, t["organizzatore_id"], "richiesta", t["tema"],
                     "Si è liberato un posto: c'è una richiesta in attesa da approvare", link, r["utente_id"])
            notifica(conn, r["utente_id"], "coda", t["tema"],
                     "Si è liberato un posto: l'organizzatore deve approvare la tua richiesta", link)
            break
        ok_c, costo_c = _incassa_ingresso(conn, tavolo_id, r["utente_id"])
        esegui(conn, "DELETE FROM richieste WHERE id = ?", (r["id"],))
        if not ok_c:
            notifica(conn, r["utente_id"], "coda", t["tema"],
                     "Si è liberato un posto, ma servivano %d stateri per entrare e non bastavano: il posto è passato al successivo" % costo_c, link)
            continue
        esegui(conn, "INSERT INTO iscrizioni (tavolo_id, utente_id, iscritto_il) VALUES (?, ?, ?)",
               (tavolo_id, r["utente_id"], datetime.now().isoformat()))
        notifica(conn, r["utente_id"], "coda", t["tema"],
                 "Si è liberato un posto: ora partecipi al banchetto!" + (" (%d stateri di ingresso)" % costo_c if costo_c else ""), link)


def dati_richieste(tavolo_id):
    uid = session.get("utente_id")
    conn = get_db()
    t = esegui(conn, "SELECT su_richiesta, organizzatore_id FROM tavoli WHERE id = ?", (tavolo_id,)).fetchone()
    out = {"su_richiesta": bool(t and t["su_richiesta"]), "mia_richiesta": None,
           "pos_coda": 0, "richieste_attesa": []}
    if uid:
        r = esegui(conn, "SELECT id, stato FROM richieste WHERE tavolo_id = ? AND utente_id = ?",
                   (tavolo_id, uid)).fetchone()
        if r:
            out["mia_richiesta"] = r["stato"]
            if r["stato"] == "coda":
                out["pos_coda"] = esegui(
                    conn, "SELECT COUNT(*) AS n FROM richieste WHERE tavolo_id = ? AND stato = ? AND id <= ?",
                    (tavolo_id, "coda", r["id"])).fetchone()["n"]
        if t and t["organizzatore_id"] == uid:
            righe = esegui(conn, """
                SELECT u.id, u.nome, u.foto_url, u.citta, u.data_nascita
                FROM richieste r JOIN utenti u ON u.id = r.utente_id
                WHERE r.tavolo_id = ? AND r.stato = ?
                ORDER BY r.id ASC
            """, (tavolo_id, "attesa")).fetchall()
            for x in righe:
                d = dict(x)
                d["eta"] = eta_da(d["data_nascita"])
                out["richieste_attesa"].append(d)
    conn.close()
    return out


@app.route("/tavolo/<int:tavolo_id>/richiesta/<int:utente_target>/<azione>", methods=["POST"])
@login_richiesto
def gestisci_richiesta(tavolo_id, utente_target, azione):
    if azione not in ("approva", "rifiuta"):
        abort(400)
    conn = get_db()
    t = esegui(conn, "SELECT tema, organizzatore_id, posti_totali, min_partecipanti FROM tavoli WHERE id = ?",
               (tavolo_id,)).fetchone()
    if not t:
        conn.close()
        abort(404)
    if t["organizzatore_id"] != session["utente_id"]:
        conn.close()
        abort(403)
    r = esegui(conn, "SELECT id FROM richieste WHERE tavolo_id = ? AND utente_id = ? AND stato = ?",
               (tavolo_id, utente_target, "attesa")).fetchone()
    if not r:
        conn.close()
        flash("Richiesta non trovata.")
        return redirect(url_for("dettaglio_tavolo", tavolo_id=tavolo_id))
    link = url_for("dettaglio_tavolo", tavolo_id=tavolo_id)
    if azione == "approva":
        n = esegui(conn, "SELECT COUNT(*) AS n FROM iscrizioni WHERE tavolo_id = ?", (tavolo_id,)).fetchone()["n"]
        if n >= t["posti_totali"]:
            conn.close()
            flash("Il banchetto è al completo: non puoi accettare altre richieste.")
            return redirect(link)
        ok_c, costo_c = _incassa_ingresso(conn, tavolo_id, utente_target)
        if not ok_c:
            notifica(conn, utente_target, "richiesta", t["tema"],
                     "L'organizzatore vorrebbe accettarti, ma per entrare servono %d stateri e non bastano: ricarica il Portafoglio" % costo_c, link)
            conn.commit()
            conn.close()
            flash("Questa persona non ha abbastanza stateri per entrare adesso: la richiesta resta in attesa e l'ho avvisata.")
            return redirect(link)
        esegui(conn, "INSERT INTO iscrizioni (tavolo_id, utente_id, iscritto_il) VALUES (?, ?, ?)",
               (tavolo_id, utente_target, datetime.now().isoformat()))
        esegui(conn, "DELETE FROM richieste WHERE id = ?", (r["id"],))
        notifica(conn, utente_target, "richiesta_ok", t["tema"],
                 "La tua richiesta è stata accettata: ora partecipi!" + (" (%d stateri di ingresso)" % costo_c if costo_c else ""),
                 link, session["utente_id"])
        if t["min_partecipanti"] and n + 1 == t["min_partecipanti"]:
            for x in esegui(conn, "SELECT utente_id FROM iscrizioni WHERE tavolo_id = ?", (tavolo_id,)).fetchall():
                notifica(conn, x["utente_id"], "confermato", t["tema"],
                         "Il banchetto è confermato: è stato raggiunto il numero minimo di partecipanti", link)
        flash("Richiesta accettata.")
    else:
        esegui(conn, "DELETE FROM richieste WHERE id = ?", (r["id"],))
        notifica(conn, utente_target, "richiesta_no", t["tema"], "La tua richiesta non è stata accettata",
                 link, session["utente_id"])
        flash("Richiesta rifiutata.")
    conn.commit()
    conn.close()
    return redirect(link)


@app.route("/tavolo/<int:tavolo_id>/ritira-richiesta", methods=["POST"])
@login_richiesto
def ritira_richiesta(tavolo_id):
    conn = get_db()
    esegui(conn, "DELETE FROM richieste WHERE tavolo_id = ? AND utente_id = ?", (tavolo_id, session["utente_id"]))
    conn.commit()
    conn.close()
    flash("Richiesta ritirata.")
    return redirect(url_for("dettaglio_tavolo", tavolo_id=tavolo_id))


def puo_scrivere(conn, uid, altro):
    if not altro or altro == uid:
        return False
    if altro in relazioni_bloccate(conn, uid):
        return False
    r = esegui(conn, "SELECT 1 AS ok FROM amici WHERE (utente_id = ? AND amico_id = ?) OR (utente_id = ? AND amico_id = ?)",
               (uid, altro, altro, uid)).fetchone()
    return r is not None or e_match(conn, uid, altro)


@app.after_request
def icona_messaggi(risposta):
    try:
        if (
            "utente_id" not in session
            or risposta.status_code != 200
            or risposta.mimetype != "text/html"
            or request.endpoint in (None, "static", "service_worker")
        ):
            return risposta
        conn = get_db()
        n = esegui(conn, "SELECT COUNT(*) AS n FROM messaggi_privati WHERE a_utente = ? AND letto = 0",
                   (session["utente_id"],)).fetchone()["n"]
        conn.close()
        badge = ""
        if n:
            badge = '<span class="campanella-n">' + (str(n) if n < 100 else "99+") + "</span>"
        html = '<a class="campanella msg-icona" href="' + url_for("elenco_messaggi") + '" aria-label="Messaggi">💬' + badge + "</a>"
        testo = risposta.get_data(as_text=True)
        if "</body>" in testo:
            risposta.set_data(testo.replace("</body>", html + "</body>", 1))
    except Exception:
        pass
    return risposta


@app.route("/messaggi")
@login_richiesto
def elenco_messaggi():
    uid = session["utente_id"]
    conn = get_db()
    ids = set()
    for sql in (
        "SELECT amico_id AS x FROM amici WHERE utente_id = ?",
        "SELECT utente_id AS x FROM amici WHERE amico_id = ?",
        "SELECT DISTINCT a_utente AS x FROM messaggi_privati WHERE da_utente = ?",
        "SELECT DISTINCT da_utente AS x FROM messaggi_privati WHERE a_utente = ?",
    ):
        for r in esegui(conn, sql, (uid,)).fetchall():
            ids.add(r["x"])
    match_ids = {r["x"] for r in esegui(conn, """
        SELECT p.salvato_id AS x
        FROM preferiti_utenti p
        JOIN preferiti_utenti q ON q.utente_id = p.salvato_id AND q.salvato_id = p.utente_id
        WHERE p.utente_id = ?
    """, (uid,)).fetchall()}
    ids |= match_ids
    ids.discard(uid)
    ids -= relazioni_bloccate(conn, uid)

    conversazioni = []
    for altro in ids:
        u = utente_per_id(conn, altro)
        if not u:
            continue
        ultimo = esegui(conn, """
            SELECT id, testo, da_utente, creato_il FROM messaggi_privati
            WHERE (da_utente = ? AND a_utente = ?) OR (da_utente = ? AND a_utente = ?)
            ORDER BY id DESC LIMIT 1
        """, (uid, altro, altro, uid)).fetchone()
        non_letti = esegui(conn, "SELECT COUNT(*) AS n FROM messaggi_privati WHERE da_utente = ? AND a_utente = ? AND letto = 0",
                           (altro, uid)).fetchone()["n"]
        try:
            ora = datetime.fromisoformat(ultimo["creato_il"]).strftime("%d/%m %H:%M") if ultimo else ""
        except (ValueError, TypeError):
            ora = ""
        conversazioni.append({
            "id": altro, "nome": u["nome"], "foto_url": u["foto_url"],
            "ultimo": (("Tu: " if ultimo["da_utente"] == uid else "") + ultimo["testo"]) if ultimo else ("Hai appena ricevuto un match!" if altro in match_ids else "Nessun messaggio ancora"),
            "ora": ora, "non_letti": int(non_letti), "ordine": ultimo["id"] if ultimo else 0,
            "match": altro in match_ids,
        })
    chat_b = esegui(conn, """
        SELECT t.id, t.tema, t.data_ora,
               (SELECT COUNT(*) FROM messaggi m WHERE m.tavolo_id = t.id) AS n,
               (SELECT m.testo FROM messaggi m WHERE m.tavolo_id = t.id ORDER BY m.id DESC LIMIT 1) AS ultimo,
               (SELECT m.creato_il FROM messaggi m WHERE m.tavolo_id = t.id ORDER BY m.id DESC LIMIT 1) AS ultimo_il
        FROM tavoli t JOIN iscrizioni i ON i.tavolo_id = t.id AND i.utente_id = ?
    """, (uid,)).fetchall()
    limite_arch = (adesso_it().replace(tzinfo=None) - timedelta(days=1)).isoformat(timespec="minutes")
    chat_attivi, chat_archiviati = [], []
    for t in chat_b:
        try:
            ora_ult = datetime.fromisoformat(t["ultimo_il"]).strftime("%d/%m %H:%M") if t["ultimo_il"] else ""
        except (ValueError, TypeError):
            ora_ult = ""
        voce = {"id": t["id"], "tema": t["tema"], "n": int(t["n"] or 0), "ultimo": t["ultimo"] or "",
                "ora": ora_ult, "ordine": t["ultimo_il"] or str(t["data_ora"] or "")}
        if str(t["data_ora"] or "") < limite_arch:
            chat_archiviati.append(voce)
        else:
            chat_attivi.append(voce)
    chat_attivi.sort(key=lambda x: x["ordine"], reverse=True)
    chat_archiviati.sort(key=lambda x: x["ordine"], reverse=True)
    conn.close()
    conversazioni.sort(key=lambda c: c["ordine"], reverse=True)
    return render_template("messaggi.html", conversazioni=conversazioni,
                           chat_attivi=chat_attivi, chat_archiviati=chat_archiviati)


@app.route("/messaggi/<int:altro_id>")
@login_richiesto
def chat_privata(altro_id):
    uid = session["utente_id"]
    conn = get_db()
    altro = utente_per_id(conn, altro_id)
    if not altro:
        conn.close()
        abort(404)
    ha_storia = esegui(conn, """
        SELECT 1 AS ok FROM messaggi_privati
        WHERE (da_utente = ? AND a_utente = ?) OR (da_utente = ? AND a_utente = ?) LIMIT 1
    """, (uid, altro_id, altro_id, uid)).fetchone()
    bloccato = altro_id in relazioni_bloccate(conn, uid)
    consentito = puo_scrivere(conn, uid, altro_id)
    conn.close()
    if altro_id == uid or bloccato or not (consentito or ha_storia):
        flash("Puoi scrivere messaggi solo ai tuoi amici.")
        return redirect(url_for("elenco_messaggi"))
    return render_template("chat_privata.html", altro=altro, puo_inviare=consentito)


@app.route("/messaggi/<int:altro_id>/lista")
@login_richiesto
def chat_privata_lista(altro_id):
    uid = session["utente_id"]
    try:
        dopo = int(request.args.get("dopo", 0))
    except ValueError:
        dopo = 0
    conn = get_db()
    if altro_id in relazioni_bloccate(conn, uid):
        conn.close()
        abort(403)
    if dopo <= 0:
        righe = esegui(conn, """
            SELECT id, testo, da_utente, creato_il FROM messaggi_privati
            WHERE (da_utente = ? AND a_utente = ?) OR (da_utente = ? AND a_utente = ?)
            ORDER BY id DESC LIMIT 100
        """, (uid, altro_id, altro_id, uid)).fetchall()
        righe = list(reversed(righe))
    else:
        righe = esegui(conn, """
            SELECT id, testo, da_utente, creato_il FROM messaggi_privati
            WHERE ((da_utente = ? AND a_utente = ?) OR (da_utente = ? AND a_utente = ?)) AND id > ?
            ORDER BY id ASC LIMIT 200
        """, (uid, altro_id, altro_id, uid, dopo)).fetchall()
    esegui(conn, "UPDATE messaggi_privati SET letto = 1 WHERE da_utente = ? AND a_utente = ? AND letto = 0",
           (altro_id, uid))
    conn.commit()
    conn.close()
    risultato = []
    for r in righe:
        try:
            ora = datetime.fromisoformat(r["creato_il"]).strftime("%d/%m %H:%M")
        except (ValueError, TypeError):
            ora = ""
        risultato.append({"id": r["id"], "testo": r["testo"], "ora": ora, "mio": r["da_utente"] == uid})
    return jsonify(risultato)


@app.route("/messaggi/<int:altro_id>/invia", methods=["POST"])
@login_richiesto
def chat_privata_invia(altro_id):
    uid = session["utente_id"]
    testo = request.form.get("testo", "").strip()[:1000]
    conn = get_db()
    if not puo_scrivere(conn, uid, altro_id):
        conn.close()
        abort(403)
    if testo:
        esegui(conn, "INSERT INTO messaggi_privati (da_utente, a_utente, testo, creato_il, letto) VALUES (?, ?, ?, ?, 0)",
               (uid, altro_id, testo, datetime.now().isoformat()))
        conn.commit()
    conn.close()
    return jsonify({"ok": True})


def e_match(conn, a, b):
    r = esegui(conn, """
        SELECT 1 AS ok FROM preferiti_utenti p
        JOIN preferiti_utenti q ON q.utente_id = p.salvato_id AND q.salvato_id = p.utente_id
        WHERE p.utente_id = ? AND p.salvato_id = ?
    """, (a, b)).fetchone()
    return r is not None


def stato_match(altro_id):
    uid = session.get("utente_id")
    if not uid or uid == altro_id:
        return {"salvato": False, "match": False}
    conn = get_db()
    r = esegui(conn, "SELECT 1 AS ok FROM preferiti_utenti WHERE utente_id = ? AND salvato_id = ?",
               (uid, altro_id)).fetchone()
    m = e_match(conn, uid, altro_id)
    conn.close()
    return {"salvato": r is not None, "match": m}


UNIONE_TABELLE = (
    ("tavoli", ("organizzatore_id",)), ("cerchi", ("creatore_id",)), ("messaggi", ("utente_id",)),
    ("iscrizioni", ("utente_id",)), ("richieste", ("utente_id",)), ("assenze", ("utente_id",)),
    ("preferiti", ("utente_id",)), ("locali_seguiti", ("utente_id",)),
    ("valutazioni_locale", ("utente_id",)), ("valutazioni_criteri", ("utente_id",)),
    ("presenze", ("utente_id", "segnalatore_id")), ("compatibilita", ("da_utente", "a_utente")),
    ("amici", ("utente_id", "amico_id")), ("bloccati", ("utente_id", "bloccato_id")),
    ("preferiti_utenti", ("utente_id", "salvato_id")), ("host_seguiti", ("utente_id", "host_id")),
    ("messaggi_privati", ("da_utente", "a_utente")), ("segnalazioni", ("da_utente", "utente_id")),
    ("notifiche", ("utente_id", "da_utente")), ("feedback_app", ("utente_id",)),
    ("cerchio_membri", ("utente_id",)), ("cerchio_posti", ("utente_id",)),
    ("inviti", ("da_id", "a_id")), ("match_origine", ("utente_a", "utente_b")),
    ("match_scartati", ("utente_id", "scartato_id")), ("modelli_tavolo", ("utente_id",)),
    ("movimenti_alx", ("utente_id",)), ("ospiti_tavolo", ("utente_id",)),
    ("premi_banchetto", ("utente_id",)), ("premi_inviti", ("invitato_id", "invitante_id")),
    ("premi_traguardi", ("utente_id",)), ("promemoria_inviati", ("utente_id",)),
    ("push_iscrizioni", ("utente_id",)), ("ricordi_tavolo", ("utente_id",)),
    ("rimborsi_pendenti", ("utente_id",)), ("wallet_alx_mov", ("utente_id",)),
    ("stateri_lotti", ("utente_id",)),
)
UNIONE_AUTORIFERIMENTI = (
    ("amici", "utente_id", "amico_id"), ("bloccati", "utente_id", "bloccato_id"),
    ("preferiti_utenti", "utente_id", "salvato_id"), ("host_seguiti", "utente_id", "host_id"),
    ("messaggi_privati", "da_utente", "a_utente"), ("segnalazioni", "da_utente", "utente_id"),
    ("compatibilita", "da_utente", "a_utente"), ("match_origine", "utente_a", "utente_b"),
    ("match_scartati", "utente_id", "scartato_id"), ("inviti", "da_id", "a_id"),
    ("premi_inviti", "invitato_id", "invitante_id"), ("notifiche", "utente_id", "da_utente"),
)


def unisci_account(conn, destino, origine):
    """Sposta tutto dall'account origine a destino e poi elimina origine."""
    assert destino != origine
    esegui(conn, "UPDATE utenti SET id = id WHERE id = ?", (destino,))
    if tabella_esiste(conn, "messaggi_privati"):
        esegui(conn, "DELETE FROM messaggi_privati WHERE (da_utente = ? AND a_utente = ?) OR (da_utente = ? AND a_utente = ?)",
               (origine, destino, destino, origine))
    n = 0
    for tab, colonne in UNIONE_TABELLE:
        if not tabella_esiste(conn, tab):
            continue
        for col in colonne:
            for r in esegui(conn, f"SELECT id FROM {tab} WHERE {col} = ?", (origine,)).fetchall():
                n += 1
                nome_sp = f"sp{n}"
                esegui(conn, f"SAVEPOINT {nome_sp}")
                try:
                    esegui(conn, f"UPDATE {tab} SET {col} = ? WHERE id = ?", (destino, r["id"]))
                    esegui(conn, f"RELEASE SAVEPOINT {nome_sp}")
                except Exception:
                    esegui(conn, f"ROLLBACK TO SAVEPOINT {nome_sp}")
                    esegui(conn, f"RELEASE SAVEPOINT {nome_sp}")
    for tab, c1, c2 in UNIONE_AUTORIFERIMENTI:
        if tabella_esiste(conn, tab):
            esegui(conn, f"DELETE FROM {tab} WHERE {c1} = {c2}")
    wo = esegui(conn, "SELECT saldo FROM wallet_alx WHERE utente_id = ?", (origine,)).fetchone()
    if wo and wo["saldo"]:
        if not esegui(conn, "SELECT 1 AS ok FROM wallet_alx WHERE utente_id = ?", (destino,)).fetchone():
            esegui(conn, "INSERT INTO wallet_alx (utente_id, saldo, creato_il) VALUES (?, 0, ?)",
                   (destino, adesso_it().isoformat()))
        esegui(conn, "UPDATE wallet_alx SET saldo = saldo + ? WHERE utente_id = ?", (wo["saldo"], destino))
    esegui(conn, "DELETE FROM wallet_alx WHERE utente_id = ?", (origine,))
    esegui(conn, "UPDATE utenti SET invitato_da = ? WHERE invitato_da = ?", (destino, origine))
    d = esegui(conn, "SELECT * FROM utenti WHERE id = ?", (destino,)).fetchone()
    o = esegui(conn, "SELECT * FROM utenti WHERE id = ?", (origine,)).fetchone()
    nuovi = {}
    for campo in ("foto_url", "bio", "citta", "professione", "formazione", "genere", "lingue",
                  "instagram", "archetipo", "data_nascita"):
        if not (d[campo] or "").strip() and (o[campo] or "").strip():
            nuovi[campo] = o[campo]
    voci = []
    for x in ((d["interessi"] or "") + "," + (o["interessi"] or "")).split(","):
        x = x.strip()
        if x and x not in voci:
            voci.append(x)
    if voci:
        nuovi["interessi"] = ", ".join(voci)
    if o["email_verificata"] and not d["email_verificata"]:
        nuovi["email_verificata"] = 1
    if o["premium"] and not d["premium"]:
        nuovi["premium"] = 1
    if (o["premium_fino"] or "") > (d["premium_fino"] or ""):
        nuovi["premium_fino"] = o["premium_fino"]
    if o["profilo_verificato"] and not d["profilo_verificato"]:
        nuovi["profilo_verificato"] = o["profilo_verificato"]
    if int(o["streak_bonus"] or 0) > int(d["streak_bonus"] or 0):
        nuovi["streak_bonus"] = o["streak_bonus"]
    g_id = o["google_id"] if (o["google_id"] and not d["google_id"]) else None
    f_id = o["facebook_id"] if (o["facebook_id"] and not d["facebook_id"]) else None
    for tab, colonne in UNIONE_TABELLE:
        if tabella_esiste(conn, tab):
            for col in colonne:
                esegui(conn, f"DELETE FROM {tab} WHERE {col} = ?", (origine,))
    cancella_utente(conn, origine)
    if g_id:
        nuovi["google_id"] = g_id
    if f_id:
        nuovi["facebook_id"] = f_id
    nuovi["unisci_nascosto"] = 1
    if nuovi:
        imposta = ", ".join(f"{k} = ?" for k in nuovi)
        esegui(conn, f"UPDATE utenti SET {imposta} WHERE id = ?", tuple(nuovi.values()) + (destino,))


def _link_base():
    base = request.url_root.rstrip("/")
    if base.startswith("http://") and "localhost" not in base and "127.0.0.1" not in base:
        base = "https://" + base[len("http://"):]
    return base


@app.route("/impostazioni/unisci/nascondi", methods=["POST"])
@login_richiesto
def unisci_nascondi():
    conn = get_db()
    esegui(conn, "UPDATE utenti SET unisci_nascosto = 1 WHERE id = ?", (session["utente_id"],))
    conn.commit()
    conn.close()
    return ("", 204)


@app.route("/impostazioni/unisci", methods=["GET", "POST"])
@login_richiesto
def unisci_account_pagina():
    import hashlib
    import secrets
    uid = session["utente_id"]
    if request.method == "POST":
        email = request.form.get("email", "").strip().lower()
        conn = get_db()
        io = utente_per_id(conn, uid)
        altro = None
        if email and email != (io["email"] or "").lower():
            altro = esegui(conn, "SELECT id, nome FROM utenti WHERE LOWER(email) = ?", (email,)).fetchone()
        if altro and altro["id"] != uid:
            ora = adesso_it()
            recenti = esegui(conn, "SELECT COUNT(*) AS n FROM unioni_account WHERE destino_id = ? AND creato_il > ?",
                             (uid, (ora - timedelta(hours=1)).isoformat())).fetchone()["n"]
            if int(recenti) < 3:
                token = secrets.token_urlsafe(32)
                esegui(conn, "INSERT INTO unioni_account (destino_id, origine_id, token_hash, scade_il, usato, creato_il) VALUES (?, ?, ?, ?, 0, ?)",
                       (uid, altro["id"], hashlib.sha256(token.encode()).hexdigest(),
                        (ora + timedelta(hours=1)).isoformat(), ora.isoformat()))
                conn.commit()
                link = _link_base() + "/unisci/conferma/" + token
                nome_mio = (io["nome"] or "").replace("<", "").replace(">", "")
                html = (
                    '<div style="background:#12286a;padding:28px 14px;font-family:Georgia,serif;">'
                    '<div style="max-width:520px;margin:0 auto;background:#f6f1e6;border:2px solid #c99a3b;border-radius:14px;padding:24px;color:#12286a;">'
                    '<h2 style="margin-top:0;letter-spacing:2px;">SYMPOSIUM</h2>'
                    '<p>Hai chiesto di unire questo account Symposium con l\'account di <b>' + nome_mio + '</b>.</p>'
                    '<p>Apri il link <b>dopo aver fatto accesso con l\'account di ' + nome_mio + '</b>: i dati di questo account passeranno a quello.</p>'
                    '<p><a href="' + link + '" style="display:inline-block;background:#12286a;color:#e2c46f;padding:10px 18px;border-radius:8px;text-decoration:none;font-weight:bold;">Conferma l\'unione</a></p>'
                    '<p style="font-size:13px;">Il link vale un\'ora e si usa una sola volta. Se non sei stato tu, ignora questa email: non succede nulla.</p>'
                    '</div></div>'
                )
                api_alexandria("POST", "/symposium/invia-email",
                               {"destinatario": email, "oggetto": "Symposium: conferma l'unione dei due account", "html": html},
                               con_chiave=True)
        conn.close()
        flash("Se l'email corrisponde a un altro account Symposium, a quell'indirizzo è arrivato un link di conferma (vale un'ora). Controlla anche la posta indesiderata.")
        return redirect(url_for("unisci_account_pagina"))
    conn = get_db()
    io = utente_per_id(conn, uid)
    conn.close()
    return render_template("unisci.html", u=io)


def _unione_valida(conn, token):
    import hashlib
    r = esegui(conn, "SELECT id, destino_id, origine_id, scade_il, usato FROM unioni_account WHERE token_hash = ?",
               (hashlib.sha256(token.encode()).hexdigest(),)).fetchone()
    if not r or r["usato"] or str(r["scade_il"]) < adesso_it().isoformat():
        return None
    return r


@app.route("/unisci/conferma/<token>", methods=["GET", "POST"])
def unisci_conferma(token):
    if not session.get("utente_id"):
        flash("Accedi con l'account in cui vuoi unire l'altro, poi riapri il link dell'email.")
        return redirect(url_for("accedi"))
    uid = session["utente_id"]
    conn = get_db()
    r = _unione_valida(conn, token)
    if not r:
        conn.close()
        flash("Il link non è valido o è scaduto. Richiedi di nuovo l'unione dalle Impostazioni.")
        return redirect(url_for("unisci_account_pagina"))
    if r["destino_id"] != uid:
        conn.close()
        flash("Questo link è per un altro account: accedi con l'account che ha richiesto l'unione e riapri il link.")
        return redirect(url_for("home"))
    origine = utente_per_id(conn, r["origine_id"])
    if not origine or e_admin(conn, origine["id"]) or origine["sospeso"]:
        conn.close()
        flash("Questo account non può essere unito.")
        return redirect(url_for("unisci_account_pagina"))
    if request.method == "POST":
        esegui(conn, "UPDATE unioni_account SET usato = 1 WHERE id = ?", (r["id"],))
        try:
            unisci_account(conn, uid, origine["id"])
            conn.commit()
        except Exception:
            conn.rollback()
            conn.close()
            flash("Non sono riuscito a unire gli account: non è stato cambiato nulla. Riprova più tardi.")
            return redirect(url_for("unisci_account_pagina"))
        conn.close()
        flash("Fatto! I due account sono ora un account solo.")
        return redirect(url_for("profilo_utente", utente_id=uid))
    riepilogo = {
        "banchetti": conta(conn, "tavoli", "organizzatore_id = ?", (origine["id"],)),
        "iscrizioni": conta(conn, "iscrizioni", "utente_id = ?", (origine["id"],)),
    }
    w = esegui(conn, "SELECT saldo FROM wallet_alx WHERE utente_id = ?", (origine["id"],)).fetchone()
    riepilogo["stateri"] = int(w["saldo"]) if w and w["saldo"] else 0
    conn.close()
    return render_template("unisci_conferma.html", origine=origine, riepilogo=riepilogo, token=token)


@app.route("/invita-amico")
@login_richiesto
def invita_amico():
    uid = session["utente_id"]
    conn = get_db()
    base = request.url_root.rstrip("/")
    if "localhost" not in base and "127.0.0.1" not in base:
        base = base.replace("http://", "https://")
    link = base + url_for("registrati") + "?invito=" + str(uid)
    righe = esegui(conn, """
        SELECT u.nome AS nome, p.importo AS importo
        FROM utenti u LEFT JOIN premi_inviti p ON p.invitato_id = u.id
        WHERE u.invitato_da = ? ORDER BY u.id DESC
    """, (uid,)).fetchall()
    conn.close()
    return render_template("invita_amico.html", link=link, codice=_codice_invito(uid), invitati=[dict(r) for r in righe],
                           premio=PREMIO_INVITO, premio_invitato=PREMIO_INVITATO, limite=LIMITE_INVITI_MESE)


def _segue_host(altro_id):
    uid = session.get("utente_id")
    if not uid or uid == altro_id:
        return False
    try:
        conn = get_db()
        r = esegui(conn, "SELECT 1 AS ok FROM host_seguiti WHERE utente_id = ? AND host_id = ?",
                   (uid, altro_id)).fetchone()
        conn.close()
        return r is not None
    except Exception:
        return False


app.jinja_env.globals["segue_host"] = _segue_host


@app.route("/utente/<int:altro_id>/segui-host", methods=["POST"])
@login_richiesto
def segui_host(altro_id):
    uid = session["utente_id"]
    if altro_id == uid:
        abort(400)
    conn = get_db()
    altro = utente_per_id(conn, altro_id)
    if not altro:
        conn.close()
        abort(404)
    if altro_id in relazioni_bloccate(conn, uid):
        conn.close()
        flash("Non puoi seguire questo utente.")
        return redirect(request.referrer or url_for("home"))
    r = esegui(conn, "SELECT id FROM host_seguiti WHERE utente_id = ? AND host_id = ?", (uid, altro_id)).fetchone()
    if r:
        esegui(conn, "DELETE FROM host_seguiti WHERE id = ?", (r["id"],))
        flash("Non segui più questo host.")
    else:
        esegui(conn, "INSERT INTO host_seguiti (utente_id, host_id) VALUES (?, ?)", (uid, altro_id))
        flash("Ora segui questo host: ti avviseremo quando pubblica un nuovo banchetto.")
    conn.commit()
    conn.close()
    return redirect(request.referrer or url_for("profilo_utente", utente_id=altro_id))


@app.route("/utente/<int:altro_id>/salva-profilo", methods=["POST"])
@login_richiesto
def salva_profilo(altro_id):
    uid = session["utente_id"]
    if altro_id == uid:
        abort(400)
    conn = get_db()
    altro = utente_per_id(conn, altro_id)
    if not altro:
        conn.close()
        abort(404)
    if altro_id in relazioni_bloccate(conn, uid):
        conn.close()
        flash("Non puoi salvare questo profilo.")
        return redirect(url_for("profilo_utente", utente_id=altro_id))
    r = esegui(conn, "SELECT id FROM preferiti_utenti WHERE utente_id = ? AND salvato_id = ?",
               (uid, altro_id)).fetchone()
    if r:
        esegui(conn, "DELETE FROM preferiti_utenti WHERE id = ?", (r["id"],))
        flash("Profilo rimosso dai preferiti.")
    else:
        esegui(conn, "INSERT INTO preferiti_utenti (utente_id, salvato_id) VALUES (?, ?)", (uid, altro_id))
        if e_match(conn, uid, altro_id):
            notifica(conn, altro_id, "match", session.get("utente_nome") or "Nuovo match",
                     "🤝 Hai un match! Ora potete scrivervi.",
                     url_for("chat_privata", altro_id=uid), uid)
            notifica(conn, uid, "match", altro["nome"],
                     "🤝 Hai un match! Ora potete scrivervi.",
                     url_for("chat_privata", altro_id=altro_id), altro_id)
            flash("🤝 È un match! Ora potete scrivervi.")
        else:
            flash("Profilo salvato nei preferiti.")
    conn.commit()
    conn.close()
    return redirect(url_for("profilo_utente", utente_id=altro_id))


SLOT_IMMAGINI = (
    ("img_banner_home", "Banner in cima alla home"),
    ("img_header", "Sfondo della testata (tutte le pagine)"),
)


def leggi_impostazione(conn, chiave):
    r = esegui(conn, "SELECT valore FROM impostazioni WHERE chiave = ?", (chiave,)).fetchone()
    return r["valore"] if r else ""


def scrivi_impostazione(conn, chiave, valore):
    if esegui(conn, "SELECT chiave FROM impostazioni WHERE chiave = ?", (chiave,)).fetchone():
        esegui(conn, "UPDATE impostazioni SET valore = ? WHERE chiave = ?", (valore, chiave))
    else:
        esegui(conn, "INSERT INTO impostazioni (chiave, valore) VALUES (?, ?)", (chiave, valore))


@app.after_request
def immagini_decorative(risposta):
    try:
        if (
            risposta.status_code != 200
            or risposta.mimetype != "text/html"
            or request.endpoint in (None, "static", "service_worker")
        ):
            return risposta
        conn = get_db()
        banner = leggi_impostazione(conn, "img_banner_home")
        header = leggi_impostazione(conn, "img_header")
        conn.close()
        if not banner and not header:
            return risposta
        testo = risposta.get_data(as_text=True)
        if header and "</head>" in testo:
            stile = ('<style>header{background-image:linear-gradient(rgba(10,74,138,.72),rgba(10,74,138,.72)),url("'
                     + header + '");background-size:cover;background-position:center}</style>')
            testo = testo.replace("</head>", stile + "</head>", 1)
        if banner and request.endpoint == "home" and "<main>" in testo:
            testo = testo.replace("<main>", '<main><img class="banner-home" src="' + banner + '" alt="">', 1)
        risposta.set_data(testo)
    except Exception:
        pass
    return risposta


@app.route("/admin/immagini", methods=["GET", "POST"])
@login_richiesto
def immagini_sito():
    conn = get_db()
    if not e_admin(conn, session["utente_id"]):
        conn.close()
        abort(403)
    if request.method == "POST":
        slot = request.form.get("slot")
        if slot not in dict(SLOT_IMMAGINI):
            conn.close()
            abort(400)
        if request.form.get("azione") == "rimuovi":
            scrivi_impostazione(conn, slot, "")
            flash("Immagine rimossa.")
        else:
            url = salva_foto(request.files.get("foto"), "decorazioni")
            if url:
                scrivi_impostazione(conn, slot, url)
                flash("Immagine aggiornata.")
        conn.commit()
        conn.close()
        return redirect(url_for("immagini_sito"))
    valori = {k: leggi_impostazione(conn, k) for k, _ in SLOT_IMMAGINI}
    conn.close()
    return render_template("immagini.html", slot=SLOT_IMMAGINI, valori=valori)


@app.after_request
def caricamento_overlay(risposta):
    try:
        if (
            risposta.status_code != 200
            or risposta.mimetype != "text/html"
            or request.endpoint in (None, "static", "service_worker")
        ):
            return risposta
        if not os.path.exists(os.path.join(app.static_folder, "img", "coppa.png")):
            return risposta
        testo = risposta.get_data(as_text=True)
        if "</body>" in testo:
            risposta.set_data(testo.replace("</body>", render_template("_caricamento.html") + "</body>", 1))
    except Exception:
        pass
    return risposta


def solo_admin(f):
    @wraps(f)
    def wrapper(*args, **kwargs):
        if "utente_id" not in session:
            flash("Accedi per continuare.")
            return redirect(url_for("accedi"))
        conn = get_db()
        ok = e_admin(conn, session["utente_id"])
        conn.close()
        if not ok:
            abort(403)
        return f(*args, **kwargs)
    return wrapper


def tabella_esiste(conn, nome):
    if USA_PG:
        r = esegui(conn, "SELECT 1 AS ok FROM information_schema.tables WHERE table_name = ?", (nome,)).fetchone()
    else:
        r = esegui(conn, "SELECT 1 AS ok FROM sqlite_master WHERE type = 'table' AND name = ?", (nome,)).fetchone()
    return r is not None


def conta(conn, tabella, dove="1 = 1", params=()):
    if not tabella_esiste(conn, tabella):
        return 0
    return int(esegui(conn, f"SELECT COUNT(*) AS n FROM {tabella} WHERE {dove}", params).fetchone()["n"])


def alx_somma(conn, dove="1 = 1", params=()):
    if not tabella_esiste(conn, "movimenti_alx"):
        return 0
    return int(esegui(conn, f"SELECT COALESCE(SUM(importo), 0) AS n FROM movimenti_alx WHERE {dove}", params).fetchone()["n"])


def dati_extra():
    conn = get_db()
    oggi = adesso_it().date()
    giorni = [oggi - timedelta(days=i) for i in range(6, -1, -1)]
    chiavi = [g.isoformat() for g in giorni]
    serie = []
    for etichetta, tabella, colonna in (
        ("Nuovi utenti", "utenti", "creato_il"),
        ("Banchetti creati", "tavoli", "creato_il"),
        ("Posti presi", "iscrizioni", "iscritto_il"),
        ("Messaggi", "messaggi", "creato_il"),
    ):
        conteggi = {k: 0 for k in chiavi}
        if tabella_esiste(conn, tabella):
            for r in esegui(conn, f"SELECT {colonna} AS d FROM {tabella} WHERE {colonna} >= ?", (chiavi[0],)).fetchall():
                k = (r["d"] or "")[:10]
                if k in conteggi:
                    conteggi[k] += 1
        valori = [conteggi[k] for k in chiavi]
        serie.append({"nome": etichetta, "valori": valori, "max": max(valori + [1]), "totale": sum(valori)})

    eta_fasce = [["18-24", 0], ["25-34", 0], ["35-44", 0], ["45-54", 0], ["55+", 0]]
    for r in esegui(conn, "SELECT data_nascita FROM utenti").fetchall():
        e = eta_da(r["data_nascita"])
        if e is None:
            continue
        if e <= 24:
            eta_fasce[0][1] += 1
        elif e <= 34:
            eta_fasce[1][1] += 1
        elif e <= 44:
            eta_fasce[2][1] += 1
        elif e <= 54:
            eta_fasce[3][1] += 1
        else:
            eta_fasce[4][1] += 1

    citta = [
        [(r["c"] or "").title(), int(r["n"])]
        for r in esegui(conn, "SELECT LOWER(TRIM(citta)) AS c, COUNT(*) AS n FROM utenti WHERE citta IS NOT NULL AND LENGTH(TRIM(citta)) > 0 GROUP BY LOWER(TRIM(citta)) ORDER BY n DESC LIMIT 8").fetchall()
    ]

    per_fascia = {f[0]: 0 for f in FASCE}
    for r in esegui(conn, "SELECT data_ora FROM tavoli").fetchall():
        f = fascia_di(r["data_ora"])
        if f in per_fascia:
            per_fascia[f] += 1
    fasce = [[f[1], per_fascia[f[0]]] for f in FASCE]

    sette_giorni = (adesso_it() - timedelta(days=7)).isoformat()
    paganti = 0
    if tabella_esiste(conn, "movimenti_alx"):
        paganti = int(esegui(conn, "SELECT COUNT(DISTINCT utente_id) AS n FROM movimenti_alx").fetchone()["n"])
    d = {
        "serie": serie,
        "etichette": [g.strftime("%d/%m") for g in giorni],
        "eta": eta_fasce,
        "eta_max": max([x[1] for x in eta_fasce] + [1]),
        "citta": citta,
        "citta_max": max([x[1] for x in citta] + [1]),
        "fasce": fasce,
        "fasce_max": max([x[1] for x in fasce] + [1]),
        "dei": conta(conn, "tavoli", "esclusivo = 1"),
        "su_richiesta": conta(conn, "tavoli", "su_richiesta = 1"),
        "in_attesa": conta(conn, "richieste", "stato = ?", ("attesa",)),
        "in_coda": conta(conn, "richieste", "stato = ?", ("coda",)),
        "amici": conta(conn, "amici"),
        "preferiti": conta(conn, "preferiti"),
        "seguiti": conta(conn, "locali_seguiti"),
        "valutazioni": conta(conn, "valutazioni_locale"),
        "con_wallet": conta(conn, "utenti", "id_alexandria IS NOT NULL"),
        "annunci": conta(conn, "notifiche", "tipo = ?", ("annuncio",)),
        "alx_totale": alx_somma(conn),
        "alx_7g": alx_somma(conn, "creato_il >= ?", (sette_giorni,)),
        "alx_premium": alx_somma(conn, "tipo = ?", ("premium",)),
        "alx_dei": alx_somma(conn, "tipo = ?", ("banchetto_dei",)),
        "alx_paganti": paganti,
        **_alx_wallet_stats(conn),
        **_locali_admin(conn),
        "servizi": _servizi_collegati(),
        "premium_attivi": conta(conn, "utenti", "premium_fino > ?", (adesso_it().isoformat(),)),
    }
    conn.close()
    return d


def dati_dashboard():
    conn = get_db()
    sette = (datetime.now() - timedelta(days=7)).isoformat()
    ora = adesso_it().strftime("%Y-%m-%dT%H:%M")
    tot_b = conta(conn, "tavoli")
    prog = conta(conn, "tavoli", "data_ora >= ?", (ora,))
    match = 0
    if tabella_esiste(conn, "preferiti_utenti"):
        match = int(esegui(conn, """
            SELECT COUNT(*) AS n FROM preferiti_utenti p
            JOIN preferiti_utenti q ON q.utente_id = p.salvato_id AND q.salvato_id = p.utente_id
        """).fetchone()["n"]) // 2
    d = {
        "utenti": conta(conn, "utenti"),
        "nuovi": conta(conn, "utenti", "creato_il >= ?", (sette,)),
        "premium": conta(conn, "utenti", "premium = 1"),
        "sospesi": conta(conn, "utenti", "sospeso = 1"),
        "banchetti": tot_b,
        "in_programma": prog,
        "conclusi": tot_b - prog,
        "iscrizioni": conta(conn, "iscrizioni"),
        "messaggi": conta(conn, "messaggi") + conta(conn, "messaggi_privati"),
        "match": match,
        "segnalazioni": conta(conn, "segnalazioni", "COALESCE(gestita, 0) = 0"),
    }
    conn.close()
    return d


PULIZIA_UTENTE = (
    ("messaggi", "utente_id = ?"),
    ("valutazioni_criteri", "utente_id = ?"),
    ("valutazioni_locale", "utente_id = ?"),
    ("presenze", "segnalatore_id = ? OR utente_id = ?"),
    ("compatibilita", "da_utente = ? OR a_utente = ?"),
    ("assenze", "utente_id = ?"),
    ("preferiti", "utente_id = ?"),
    ("locali_seguiti", "utente_id = ?"),
    ("richieste", "utente_id = ?"),
    ("amici", "utente_id = ? OR amico_id = ?"),
    ("bloccati", "utente_id = ? OR bloccato_id = ?"),
    ("preferiti_utenti", "utente_id = ? OR salvato_id = ?"),
    ("host_seguiti", "utente_id = ? OR host_id = ?"),
    ("messaggi_privati", "da_utente = ? OR a_utente = ?"),
    ("segnalazioni", "da_utente = ? OR utente_id = ?"),
    ("notifiche", "utente_id = ? OR da_utente = ?"),
    ("feedback_app", "utente_id = ?"),
    ("reset_password", "utente_id = ?"),
    ("iscrizioni", "utente_id = ?"),
    ("quote_ingresso", "utente_id = ?"),
    ("stateri_lotti", "utente_id = ?"),
    ("unioni_account", "destino_id = ? OR origine_id = ?"),
)


def cancella_utente(conn, uid):
    ids = [r["id"] for r in esegui(conn, "SELECT id FROM tavoli WHERE organizzatore_id = ?", (uid,)).fetchall()]
    cancella_tavoli(conn, ids)
    for tab, dove in PULIZIA_UTENTE:
        if tabella_esiste(conn, tab):
            esegui(conn, f"DELETE FROM {tab} WHERE {dove}", (uid,) * dove.count("?"))
    esegui(conn, "DELETE FROM utenti WHERE id = ?", (uid,))


@app.context_processor
def admin_ctx():
    return {"immagini_ok": "immagini_sito" in app.view_functions}


@app.before_request
def controlla_sospeso():
    if "utente_id" not in session or request.endpoint in (None, "static", "service_worker"):
        return None
    try:
        conn = get_db()
        r = esegui(conn, "SELECT sospeso FROM utenti WHERE id = ?", (session["utente_id"],)).fetchone()
        conn.close()
    except Exception:
        return None
    if r and r["sospeso"]:
        session.clear()
        flash("Il tuo account è stato sospeso. Contatta il gestore di Symposium.")
        return redirect(url_for("accedi"))
    return None


@app.route("/admin/utenti")
@solo_admin
def admin_utenti():
    q = request.args.get("q", "").strip()
    conn = get_db()
    utenti = esegui(conn, """
        SELECT id, nome, email, citta, premium, sospeso, creato_il FROM utenti
        WHERE LOWER(nome) LIKE LOWER(?) OR LOWER(email) LIKE LOWER(?)
        ORDER BY id DESC LIMIT 200
    """, (f"%{q}%", f"%{q}%")).fetchall()
    conn.close()
    return render_template("admin_utenti.html", utenti=utenti, q=q)


@app.route("/admin/utente/<int:bersaglio>/sospendi", methods=["POST"])
@solo_admin
def admin_utente_sospendi(bersaglio):
    conn = get_db()
    if bersaglio == session["utente_id"] or e_admin(conn, bersaglio):
        conn.close()
        flash("Non puoi sospendere un amministratore.")
        return redirect(request.referrer or url_for("admin_utenti"))
    r = esegui(conn, "SELECT sospeso FROM utenti WHERE id = ?", (bersaglio,)).fetchone()
    if not r:
        conn.close()
        abort(404)
    nuovo = 0 if r["sospeso"] else 1
    esegui(conn, "UPDATE utenti SET sospeso = ? WHERE id = ?", (nuovo, bersaglio))
    conn.commit()
    conn.close()
    flash("Utente sospeso." if nuovo else "Utente riattivato.")
    return redirect(request.referrer or url_for("admin_utenti"))


@app.route("/admin/utente/<int:bersaglio>/elimina", methods=["POST"])
@solo_admin
def admin_utente_elimina(bersaglio):
    conn = get_db()
    if bersaglio == session["utente_id"] or e_admin(conn, bersaglio):
        conn.close()
        flash("Non puoi eliminare un amministratore.")
        return redirect(request.referrer or url_for("admin_utenti"))
    if not utente_per_id(conn, bersaglio):
        conn.close()
        abort(404)
    cancella_utente(conn, bersaglio)
    conn.commit()
    conn.close()
    flash("Utente eliminato.")
    return redirect(request.referrer or url_for("admin_utenti"))


@app.route("/admin/banchetti")
@solo_admin
def admin_banchetti():
    conn = get_db()
    righe = esegui(conn, """
        SELECT t.id, t.tema, t.data_ora, t.citta, t.esclusivo, t.posti_totali, u.nome AS org,
               (SELECT COUNT(*) FROM iscrizioni i WHERE i.tavolo_id = t.id) AS iscritti
        FROM tavoli t LEFT JOIN utenti u ON u.id = t.organizzatore_id
        ORDER BY t.id DESC LIMIT 200
    """).fetchall()
    conn.close()
    return render_template("admin_banchetti.html", banchetti=righe)


@app.route("/admin/banchetto/<int:tavolo_id>/elimina", methods=["POST"])
@solo_admin
def admin_banchetto_elimina(tavolo_id):
    conn = get_db()
    cancella_tavoli(conn, [tavolo_id])
    conn.commit()
    conn.close()
    flash("Banchetto eliminato.")
    return redirect(url_for("admin_banchetti"))


@app.route("/admin/segnalazioni")
@solo_admin
def admin_segnalazioni():
    conn = get_db()
    righe = esegui(conn, """
        SELECT s.id, s.motivo, s.creato_il, s.gestita, s.utente_id AS contro_id,
               a.nome AS da_nome, b.nome AS contro_nome, b.sospeso AS contro_sospeso
        FROM segnalazioni s
        LEFT JOIN utenti a ON a.id = s.da_utente
        LEFT JOIN utenti b ON b.id = s.utente_id
        ORDER BY s.gestita ASC, s.id DESC LIMIT 200
    """).fetchall()
    conn.close()
    return render_template("admin_segnalazioni.html", segnalazioni=righe)


@app.route("/admin/segnalazione/<int:sid>/gestita", methods=["POST"])
@solo_admin
def admin_segnalazione_gestita(sid):
    conn = get_db()
    r = esegui(conn, "SELECT gestita FROM segnalazioni WHERE id = ?", (sid,)).fetchone()
    if not r:
        conn.close()
        abort(404)
    esegui(conn, "UPDATE segnalazioni SET gestita = ? WHERE id = ?", (0 if r["gestita"] else 1, sid))
    conn.commit()
    conn.close()
    return redirect(request.referrer or url_for("admin_segnalazioni"))


@app.route("/admin/annuncio", methods=["POST"])
@solo_admin
def admin_annuncio():
    testo = request.form.get("testo", "").strip()[:300]
    if not testo:
        flash("Scrivi il testo dell'annuncio.")
        return redirect(url_for("admin"))
    conn = get_db()
    ids = [r["id"] for r in esegui(conn, "SELECT id FROM utenti WHERE COALESCE(sospeso, 0) = 0").fetchall()]
    for i in ids:
        notifica(conn, i, "annuncio", "Symposium", testo, url_for("home"))
    conn.commit()
    conn.close()
    flash(f"Annuncio inviato a {len(ids)} utenti.")
    return redirect(url_for("admin"))


@app.route("/admin/sso")
def admin_sso():
    import base64
    import hashlib
    import hmac
    import json
    import time
    segreto = os.environ.get("ADMIN_SSO_SECRET", "")
    token = request.args.get("token", "")
    if not segreto or "." not in token or not admin_email():
        abort(404)
    corpo, firma = token.rsplit(".", 1)
    atteso = hmac.new(segreto.encode(), corpo.encode(), hashlib.sha256).hexdigest()
    if not hmac.compare_digest(atteso, firma):
        abort(403)
    try:
        dati = json.loads(base64.urlsafe_b64decode(corpo + "=" * (-len(corpo) % 4)).decode())
        scadenza = int(dati["exp"])
    except Exception:
        abort(400)
    if scadenza < time.time() or scadenza > time.time() + 300:
        abort(403)
    conn = get_db()
    u = esegui(conn, "SELECT id, nome FROM utenti WHERE LOWER(email) = ?", (admin_email(),)).fetchone()
    if not u:
        import secrets
        nuovo_id = inserisci(
            conn,
            "INSERT INTO utenti (nome, email, password_hash, interessi, creato_il) VALUES (?, ?, ?, ?, ?)",
            ("Amministratore Symposium", admin_email(), generate_password_hash(secrets.token_hex(32)),
             "", datetime.now().isoformat())
        )
        conn.commit()
        u = {"id": nuovo_id, "nome": "Amministratore Symposium"}
    conn.close()
    session["utente_id"] = u["id"]
    session["utente_nome"] = u["nome"]
    return redirect(url_for("admin"))


def api_alexandria(metodo, percorso, corpo=None, con_chiave=False):
    import json
    import urllib.error
    import urllib.request
    base = os.environ.get("ALEXANDRIA_API_URL", "").strip().rstrip("/")
    if not base:
        return None, None
    intestazioni = {"Content-Type": "application/json"}
    if con_chiave:
        chiave = os.environ.get("ALEXANDRIA_API_KEY", "").strip()
        if not chiave:
            return None, None
        intestazioni["X-Symposium-Key"] = chiave
    dati = json.dumps(corpo).encode() if corpo is not None else None
    richiesta = urllib.request.Request(base + percorso, data=dati, headers=intestazioni, method=metodo)
    try:
        with urllib.request.urlopen(richiesta, timeout=25) as r:
            return r.status, json.loads(r.read().decode() or "null")
    except urllib.error.HTTPError as e:
        try:
            return e.code, json.loads(e.read().decode())
        except Exception:
            return e.code, None
    except Exception:
        return None, None


@app.route("/wallet")
@login_richiesto
def wallet():
    conn = get_db()
    uid = session["utente_id"]
    r = esegui(conn, "SELECT saldo FROM wallet_alx WHERE utente_id = ?", (uid,)).fetchone()
    mov = []
    scad = []
    if r:
        _scadenze(conn, uid)
        conn.commit()
        r = esegui(conn, "SELECT saldo FROM wallet_alx WHERE utente_id = ?", (uid,)).fetchone()
        mov = esegui(conn, "SELECT tipo, importo, creato_il FROM wallet_alx_mov WHERE utente_id = ? ORDER BY creato_il DESC LIMIT 10",
                     (uid,)).fetchall()
        for l in esegui(conn, "SELECT residuo, scade_il FROM stateri_lotti WHERE utente_id = ? AND residuo > 0 ORDER BY scade_il LIMIT 5",
                        (uid,)).fetchall():
            try:
                g = datetime.fromisoformat(l["scade_il"]).strftime("%d/%m")
            except (TypeError, ValueError):
                continue
            scad.append({"n": int(l["residuo"]), "data": g})
    conn.close()
    return render_template("wallet_alx.html", aperto=r is not None, scadenze=scad,
                           saldo=int(r["saldo"] or 0) if r else 0, movimenti=mov)


def pos_da_cookie():
    valore = request.cookies.get("pos", "")
    try:
        a, b = valore.split("_")
        lat, lng = float(a), float(b)
    except ValueError:
        return None
    if not (-90 <= lat <= 90 and -180 <= lng <= 180):
        return None
    return lat, lng


def distanza_km(lat1, lng1, lat2, lng2):
    import math
    r = 6371.0
    f1, f2 = math.radians(lat1), math.radians(lat2)
    df = f2 - f1
    dl = math.radians(lng2 - lng1)
    x = math.sin(df / 2) ** 2 + math.cos(f1) * math.cos(f2) * math.sin(dl / 2) ** 2
    return 2 * r * math.asin(math.sqrt(x))


@app.context_processor
def posizione_ctx():
    return {
        "pos_attiva": pos_da_cookie() is not None,
        "raggio_sel": request.args.get("raggio", ""),
        "vicini_sel": request.args.get("vicini") == "1",
    }


@app.after_request
def popup_posizione(risposta):
    try:
        if (
            risposta.status_code != 200
            or risposta.mimetype != "text/html"
            or request.endpoint != "home"
        ):
            return risposta
        testo = risposta.get_data(as_text=True)
        if "</body>" in testo:
            risposta.set_data(testo.replace(
                "</body>",
                render_template("_posizione.html", pos_attiva=pos_da_cookie() is not None) + "</body>", 1))
    except Exception:
        pass
    return risposta


def prezzo_alx(conn, chiave, predefinito):
    r = esegui(conn, "SELECT valore FROM impostazioni WHERE chiave = ?", (chiave,)).fetchone()
    try:
        return int(r["valore"]) if r else predefinito
    except (TypeError, ValueError):
        return predefinito


def salva_prezzo_alx(conn, chiave, valore):
    if esegui(conn, "SELECT chiave FROM impostazioni WHERE chiave = ?", (chiave,)).fetchone():
        esegui(conn, "UPDATE impostazioni SET valore = ? WHERE chiave = ?", (str(valore), chiave))
    else:
        esegui(conn, "INSERT INTO impostazioni (chiave, valore) VALUES (?, ?)", (chiave, str(valore)))


def spendi_alx(conn, uid, importo, tipo="altro"):
    if e_admin(conn, uid):
        return True, ""
    u = utente_per_id(conn, uid)
    if not u:
        return False, "Utente non trovato."
    _scadenze(conn, uid)
    r = esegui(conn, "SELECT saldo FROM wallet_alx WHERE utente_id = ?", (uid,)).fetchone()
    if not r:
        return False, "Apri il tuo Portafoglio dal menu per pagare in stateri."
    if int(r["saldo"] or 0) < int(importo):
        return False, "Stateri insufficienti nel tuo Portafoglio."
    esegui(conn, "UPDATE wallet_alx SET saldo = saldo - ? WHERE utente_id = ?", (int(importo), uid))
    _usa_lotti(conn, uid, importo)
    esegui(conn, "INSERT INTO wallet_alx_mov (utente_id, tipo, importo, creato_il) VALUES (?, ?, ?, ?)",
           (uid, tipo, int(importo), adesso_it().isoformat()))
    esegui(conn, "INSERT INTO movimenti_alx (utente_id, tipo, importo, creato_il) VALUES (?, ?, ?, ?)",
           (uid, tipo, int(importo), adesso_it().isoformat()))
    return True, ""


@app.context_processor
def prezzi_ctx():
    if request.endpoint not in ("admin", "pagina_premium", "nuovo_tavolo"):
        return {}
    conn = get_db()
    d = {
        "prezzo_premium": prezzo_alx(conn, "prezzo_premium_mensile", 1000),
        "prezzo_dei": prezzo_alx(conn, "prezzo_banchetto_dei", 200),
        "inviti_settimana_v": prezzo_alx(conn, "inviti_settimana", 30),
        "pacchetto_inviti_n_v": prezzo_alx(conn, "pacchetto_inviti_n", 20),
        "prezzo_pacchetto_v": prezzo_alx(conn, "prezzo_pacchetto_inviti", 100),
        "limite_google_v": prezzo_alx(conn, "limite_google_giorno", 300),
        "prezzo_evidenza_v": prezzo_alx(conn, "prezzo_evidenza", 50),
        "pag_attivo": pagamento_attivo(conn),
        "premium_fino": None,
    }
    uid = session.get("utente_id")
    if uid:
        r = esegui(conn, "SELECT premium_fino FROM utenti WHERE id = ?", (uid,)).fetchone()
        if r and r["premium_fino"] and r["premium_fino"] > adesso_it().isoformat():
            try:
                d["premium_fino"] = datetime.fromisoformat(r["premium_fino"]).strftime("%d/%m/%Y")
            except ValueError:
                pass
    conn.close()
    return d


@app.route("/premium/acquista", methods=["POST"])
@login_richiesto
def premium_acquista():
    uid = session["utente_id"]
    conn = get_db()
    if not pagamento_attivo(conn):
        conn.close()
        flash("Il Premium è gratuito per tutti, per ora.")
        return redirect(url_for("pagina_premium"))
    costo = prezzo_alx(conn, "prezzo_premium_mensile", 1000)
    if costo > 0:
        ok, msg = spendi_alx(conn, uid, costo, "premium")
        if not ok:
            conn.close()
            flash(msg)
            return redirect(url_for("pagina_premium"))
    r = esegui(conn, "SELECT premium_fino FROM utenti WHERE id = ?", (uid,)).fetchone()
    base = adesso_it()
    if r and r["premium_fino"] and r["premium_fino"] > base.isoformat():
        try:
            base = datetime.fromisoformat(r["premium_fino"])
        except ValueError:
            pass
    nuova = base + timedelta(days=30)
    esegui(conn, "UPDATE utenti SET premium_fino = ? WHERE id = ?", (nuova.isoformat(), uid))
    conn.commit()
    conn.close()
    flash("Premium attivo fino al " + nuova.strftime("%d/%m/%Y") + ".")
    return redirect(url_for("pagina_premium"))


@app.route("/admin/prezzi", methods=["POST"])
@solo_admin
def admin_prezzi():
    try:
        pp = int(request.form.get("prezzo_premium", ""))
        pd = int(request.form.get("prezzo_dei", ""))
    except ValueError:
        flash("Inserisci due numeri interi.")
        return redirect(url_for("admin"))
    if not (0 <= pp <= 100000 and 0 <= pd <= 100000):
        flash("I prezzi devono essere tra 0 e 100000 stateri.")
        return redirect(url_for("admin"))
    conn = get_db()
    salva_prezzo_alx(conn, "prezzo_premium_mensile", pp)
    salva_prezzo_alx(conn, "prezzo_banchetto_dei", pd)
    for campo, chiave, massimo in (
        ("inviti_settimana", "inviti_settimana", 1000),
        ("pacchetto_inviti_n", "pacchetto_inviti_n", 1000),
        ("prezzo_pacchetto", "prezzo_pacchetto_inviti", 100000),
        ("limite_google", "limite_google_giorno", 100000),
        ("prezzo_evidenza", "prezzo_evidenza", 100000),
    ):
        try:
            valore = int(request.form.get(campo, ""))
        except ValueError:
            continue
        if 0 <= valore <= massimo:
            salva_prezzo_alx(conn, chiave, valore)
    conn.commit()
    conn.close()
    flash("Prezzi aggiornati.")
    return redirect(url_for("admin"))


@app.route("/password-dimenticata", methods=["GET", "POST"])
def password_dimenticata():
    if request.method == "POST":
        import hashlib
        import secrets
        email = request.form.get("email", "").strip().lower()
        conn = get_db()
        u = None
        if email:
            u = esegui(conn, "SELECT id, nome FROM utenti WHERE LOWER(email) = ?", (email,)).fetchone()
        if u:
            ora = adesso_it()
            recenti = esegui(conn, "SELECT COUNT(*) AS n FROM reset_password WHERE utente_id = ? AND creato_il > ?",
                             (u["id"], (ora - timedelta(hours=1)).isoformat())).fetchone()["n"]
            if int(recenti) < 3:
                token = secrets.token_urlsafe(32)
                esegui(conn, "INSERT INTO reset_password (utente_id, token_hash, scade_il, usato, creato_il) VALUES (?, ?, ?, 0, ?)",
                       (u["id"], hashlib.sha256(token.encode()).hexdigest(),
                        (ora + timedelta(hours=1)).isoformat(), ora.isoformat()))
                conn.commit()
                base = request.url_root.rstrip("/")
                if base.startswith("http://") and "localhost" not in base and "127.0.0.1" not in base:
                    base = "https://" + base[len("http://"):]
                link = base + "/reset-password/" + token
                html = (
                    '<div style="background:#12286a;padding:28px 14px;font-family:Georgia,serif;">'
                    '<div style="max-width:520px;margin:0 auto;background:#f6f1e6;border:2px solid #c99a3b;border-radius:14px;padding:24px;color:#12286a;">'
                    '<h2 style="margin-top:0;letter-spacing:2px;">SYMPOSIUM</h2>'
                    '<p>Ciao ' + (u["nome"] or "").replace("<", "").replace(">", "") + ', hai chiesto di scegliere una nuova password.</p>'
                    '<p><a href="' + link + '" style="display:inline-block;background:#12286a;color:#e2c46f;padding:10px 18px;border-radius:8px;text-decoration:none;font-weight:bold;">Scegli la nuova password</a></p>'
                    '<p style="font-size:13px;">Il link vale un\'ora e si usa una sola volta. Se non sei stato tu, ignora questa email: la tua password resta quella di prima.</p>'
                    '</div></div>'
                )
                api_alexandria("POST", "/symposium/invia-email",
                               {"destinatario": email, "oggetto": "Symposium: scegli una nuova password", "html": html},
                               con_chiave=True)
        conn.close()
        flash("Se l'email è registrata, riceverai un link per scegliere una nuova password. Controlla anche la posta indesiderata.")
        return redirect(url_for("password_dimenticata"))
    return render_template("password_dimenticata.html")


@app.route("/reset-password/<token>", methods=["GET", "POST"])
def reset_password_pagina(token):
    import hashlib
    th = hashlib.sha256(token.encode()).hexdigest()
    conn = get_db()
    r = esegui(conn, "SELECT id, utente_id, scade_il, usato FROM reset_password WHERE token_hash = ?", (th,)).fetchone()
    valido = bool(r and not r["usato"] and r["scade_il"] and r["scade_il"] > adesso_it().isoformat())
    if not valido:
        conn.close()
        flash("Il link non è valido o è scaduto: richiedine uno nuovo.")
        return redirect(url_for("password_dimenticata"))
    if request.method == "POST":
        nuova = request.form.get("nuova", "")
        conferma = request.form.get("conferma", "")
        if len(nuova) < 6:
            conn.close()
            flash("La password deve avere almeno 6 caratteri.")
            return render_template("reset_password.html", token=token)
        if nuova != conferma:
            conn.close()
            flash("Le due password non coincidono.")
            return render_template("reset_password.html", token=token)
        esegui(conn, "UPDATE utenti SET password_hash = ? WHERE id = ?",
               (generate_password_hash(nuova), r["utente_id"]))
        esegui(conn, "UPDATE reset_password SET usato = 1 WHERE utente_id = ?", (r["utente_id"],))
        conn.commit()
        conn.close()
        flash("Password aggiornata: ora puoi accedere.")
        return redirect(url_for("accedi"))
    conn.close()
    return render_template("reset_password.html", token=token)


TABELLE_BACKUP = (
    "utenti", "locali", "tavoli", "iscrizioni", "messaggi", "valutazioni_locale",
    "valutazioni_criteri", "presenze", "compatibilita", "assenze", "notifiche",
    "preferiti", "locali_seguiti", "richieste", "amici", "bloccati", "segnalazioni",
    "messaggi_privati", "preferiti_utenti", "host_seguiti", "impostazioni", "movimenti_alx",
)


@app.route("/admin/backup")
@solo_admin
def admin_backup():
    import json
    from flask import Response
    conn = get_db()
    dati = {"creato_il": adesso_it().isoformat(), "tabelle": {}}
    for nome in TABELLE_BACKUP:
        if tabella_esiste(conn, nome):
            righe = esegui(conn, f"SELECT * FROM {nome}").fetchall()
            dati["tabelle"][nome] = [dict(r) for r in righe]
    conn.close()
    contenuto = json.dumps(dati, ensure_ascii=False, indent=1, default=str)
    nome_file = "symposium-backup-" + adesso_it().strftime("%Y%m%d") + ".json"
    return Response(
        contenuto,
        mimetype="application/json",
        headers={"Content-Disposition": "attachment; filename=" + nome_file},
    )


@app.after_request
def banner_gradimento(risposta):
    try:
        if (
            "utente_id" not in session
            or risposta.status_code != 200
            or risposta.mimetype != "text/html"
            or request.endpoint != "home"
        ):
            return risposta
        ora = adesso_it()
        conn = get_db()
        u = esegui(conn, "SELECT creato_il, banner_nascosto_fino FROM utenti WHERE id = ?",
                   (session["utente_id"],)).fetchone()
        forza = request.args.get("gradimento") == "1" and e_admin(conn, session["utente_id"])
        conn.close()
        if not u:
            return risposta
        if not forza:
            if u["banner_nascosto_fino"] and u["banner_nascosto_fino"] > ora.isoformat():
                return risposta
            if not u["creato_il"] or u["creato_il"] > (ora - timedelta(days=2)).isoformat():
                return risposta
        testo = risposta.get_data(as_text=True)
        if "</body>" in testo:
            html = render_template("_gradimento.html", store=os.environ.get("PLAYSTORE_URL", "").strip())
            risposta.set_data(testo.replace("</body>", html + "</body>", 1))
    except Exception:
        pass
    return risposta


@app.route("/gradimento/risposta", methods=["POST"])
@login_richiesto
def gradimento_risposta():
    dati = request.get_json(silent=True) or {}
    r = dati.get("risposta")
    if r not in ("adoro", "cosi", "no", "dopo"):
        abort(400)
    ora = adesso_it()
    giorni = 14 if r == "dopo" else 180
    conn = get_db()
    if r != "dopo":
        esegui(conn, "INSERT INTO feedback_app (utente_id, risposta, creato_il) VALUES (?, ?, ?)",
               (session["utente_id"], r, ora.isoformat()))
    esegui(conn, "UPDATE utenti SET banner_nascosto_fino = ? WHERE id = ?",
           ((ora + timedelta(days=giorni)).isoformat(), session["utente_id"]))
    conn.commit()
    conn.close()
    return jsonify({"ok": True})


@app.route("/gradimento/testo", methods=["POST"])
@login_richiesto
def gradimento_testo():
    dati = request.get_json(silent=True) or {}
    testo = str(dati.get("testo", "")).strip()[:1000]
    if not testo:
        return jsonify({"ok": False})
    conn = get_db()
    r = esegui(conn, "SELECT id FROM feedback_app WHERE utente_id = ? ORDER BY id DESC LIMIT 1",
               (session["utente_id"],)).fetchone()
    if r:
        esegui(conn, "UPDATE feedback_app SET testo = ? WHERE id = ?", (testo, r["id"]))
    conn.commit()
    conn.close()
    return jsonify({"ok": True})


@app.route("/admin/feedback")
@solo_admin
def admin_feedback():
    conn = get_db()
    conteggi = {"adoro": 0, "cosi": 0, "no": 0}
    for r in esegui(conn, "SELECT risposta, COUNT(*) AS n FROM feedback_app GROUP BY risposta").fetchall():
        if r["risposta"] in conteggi:
            conteggi[r["risposta"]] = int(r["n"])
    righe = esegui(conn, """
        SELECT f.risposta, f.testo, f.creato_il, u.nome
        FROM feedback_app f LEFT JOIN utenti u ON u.id = f.utente_id
        WHERE f.testo IS NOT NULL AND LENGTH(f.testo) > 0
        ORDER BY f.id DESC LIMIT 100
    """).fetchall()
    conn.close()
    return render_template("admin_feedback.html", conteggi=conteggi, commenti=righe)


@app.context_processor
def tipologie_ctx():
    imm = {}
    if request.endpoint in ("home", "dettaglio_tavolo", "mappa", "nuovo_tavolo"):
        try:
            conn = get_db()
            imm = {r["slug"]: r["url"] for r in esegui(conn, "SELECT slug, url FROM immagini_tipologie").fetchall()}
            conn.close()
        except Exception:
            imm = {}
        base = {t["slug"]: "/static/tipologie/%s.jpg" % t["slug"] for _g, _el in GRUPPI_TIPOLOGIE for t in _el}
        base.update({k: u for k, u in imm.items() if u})
        imm = base
    return {
        "GRUPPI_TIPOLOGIE": GRUPPI_TIPOLOGIE,
        "TIPOLOGIE_PER_SLUG": TIPOLOGIE_PER_SLUG,
        "IMM_TIP": imm,
        "tipologia_sel": request.args.get("tipologia", ""),
        "GRUPPI_INTERESSI": GRUPPI_INTERESSI,
        "LINGUE": LINGUE,
        "suggeriti_sel": request.args.get("suggeriti") == "1",
    }


def _tipologia_di(tavolo_id):
    try:
        conn = get_db()
        r = esegui(conn, "SELECT tipologia FROM tavoli WHERE id = ?", (tavolo_id,)).fetchone()
        conn.close()
        return r["tipologia"] if r and r["tipologia"] else None
    except Exception:
        return None


app.jinja_env.globals["tipologia_di"] = _tipologia_di


@app.route("/admin/tipologie", methods=["GET", "POST"])
@solo_admin
def admin_tipologie():
    conn = get_db()
    if request.method == "POST":
        slug = request.form.get("slug", "")
        if slug not in TIPOLOGIE_PER_SLUG:
            conn.close()
            abort(400)
        url = salva_foto(request.files.get("immagine"), "tipologie")
        if url:
            if esegui(conn, "SELECT slug FROM immagini_tipologie WHERE slug = ?", (slug,)).fetchone():
                esegui(conn, "UPDATE immagini_tipologie SET url = ? WHERE slug = ?", (url, slug))
            else:
                esegui(conn, "INSERT INTO immagini_tipologie (slug, url) VALUES (?, ?)", (slug, url))
            conn.commit()
            flash("Immagine salvata.")
        conn.close()
        return redirect(url_for("admin_tipologie") + "#" + slug)
    immagini = {r["slug"]: r["url"] for r in esegui(conn, "SELECT slug, url FROM immagini_tipologie").fetchall()}
    conn.close()
    return render_template("admin_tipologie.html", immagini=immagini)


MAPPA_TIP_INTERESSI = {
    "convivio-estia": ["Cucina", "Nuove amicizie"],
    "xenia": ["Nuove amicizie", "Viaggi"],
    "baccanale": ["Musica dal vivo", "Vino"],
    "saturnali": ["Nuove amicizie"],
    "consesso-afrodite": ["Nuove amicizie"],
    "sissizio": ["Imprenditoria", "Nuove amicizie"],
    "convito-olimpia": ["Calcio", "Running", "Palestra", "Nuoto", "Ciclismo"],
    "parnaso": ["Letteratura", "Arte", "Filosofia", "Poesia"],
    "calliope": ["Letteratura", "Poesia"],
    "talia": ["Teatro", "Cinema"],
    "euterpe": ["Karaoke", "Musica dal vivo", "Suonare uno strumento", "Musica classica", "Jazz", "Pop", "Rock"],
    "clio": ["Storia", "Archeologia", "Mitologia"],
    "urania": ["Astronomia", "Scienza"],
    "melpomene": ["Teatro", "Cinema"],
    "agone": ["Giochi da tavolo", "Quiz ed enigmi", "Videogiochi"],
    "palamede": ["Giochi da tavolo", "Giochi di ruolo", "Scacchi"],
    "delfi": ["Quiz ed enigmi", "Mitologia"],
    "atena": ["Scacchi", "Giochi da tavolo"],
    "edipo": ["Quiz ed enigmi", "Giochi di ruolo"],
    "eracle": ["Trekking", "Palestra", "Running", "Arti marziali", "Calcio", "Ciclismo", "Nuoto"],
    "ermes-tregua": ["Nuove amicizie"],
    "pandora": ["Nuove amicizie"],
    "dioniso": ["Vino", "Birra artigianale"],
    "demetra": ["Cucina tipica", "Cucina"],
    "ambrosia": ["Pasticceria", "Cucina"],
    "eos": ["Pasticceria", "Cucina"],
    "agora": ["Imprenditoria", "Tecnologia"],
    "ermes-lingua": ["Lingue straniere", "Viaggi"],
    "artemide": ["Natura", "Animali", "Trekking", "Campeggio"],
    "ade": ["Nuove amicizie"],
    "olimpo": ["Mitologia", "Storia"],
    "immortali": ["Mitologia", "Arte"],
    "zeus": ["Mitologia", "Filosofia"],
}


def interessi_tavolo(tipologia, tema):
    import re as _re
    nomi = list(MAPPA_TIP_INTERESSI.get(tipologia or "", []))
    testo = (tema or "").lower()
    for _g, voci in GRUPPI_INTERESSI:
        for v in voci:
            if len(v) >= 4 and v not in nomi and _re.search(r"\b" + _re.escape(v.lower()) + r"\b", testo):
                nomi.append(v)
    return nomi


def _limiti_di(tavolo_id):
    try:
        conn = get_db()
        r = esegui(conn, "SELECT raggio_km, gusto_limite FROM tavoli WHERE id = ?", (tavolo_id,)).fetchone()
        conn.close()
        if not r:
            return {"raggio_km": None, "gusto": False}
        return {"raggio_km": r["raggio_km"] or None, "gusto": bool(r["gusto_limite"])}
    except Exception:
        return {"raggio_km": None, "gusto": False}


app.jinja_env.globals["limiti_di"] = _limiti_di


_CACHE_FOTO = {}


def _google_json(metodo, url, corpo=None, campi=None):
    import json
    import urllib.request
    chiave = os.environ.get("GOOGLE_PLACES_KEY", "").strip()
    if not chiave:
        return None
    intest = {"Content-Type": "application/json", "X-Goog-Api-Key": chiave}
    if campi:
        intest["X-Goog-FieldMask"] = campi
    dati = json.dumps(corpo).encode() if corpo is not None else None
    richiesta = urllib.request.Request(url, data=dati, headers=intest, method=metodo)
    try:
        with urllib.request.urlopen(richiesta, timeout=8) as r:
            return json.loads(r.read().decode() or "null")
    except Exception:
        return None


def _google_conta(conn):
    giorno = adesso_it().strftime("%Y-%m-%d")
    riga = esegui(conn, "SELECT n FROM google_uso WHERE giorno = ?", (giorno,)).fetchone()
    limite = prezzo_alx(conn, "limite_google_giorno", 300)
    usate = int(riga["n"]) if riga and riga["n"] else 0
    if usate >= limite:
        return False
    if riga:
        esegui(conn, "UPDATE google_uso SET n = n + 1 WHERE giorno = ?", (giorno,))
    else:
        esegui(conn, "INSERT INTO google_uso (giorno, n) VALUES (?, 1)", (giorno,))
    conn.commit()
    return True


def _foto_locale(tavolo_id):
    import time
    if not os.environ.get("GOOGLE_PLACES_KEY", "").strip():
        return None
    ora = time.time()
    voce = _CACHE_FOTO.get(tavolo_id)
    if voce and voce[0] > ora:
        return voce[1]
    risultato = None
    try:
        conn = get_db()
        t = esegui(conn, """
            SELECT t.lat, t.lng, t.citta, l.id AS lid, l.nome, l.google_place_id, t.a_casa
            FROM tavoli t LEFT JOIN locali l ON t.locale_id = l.id
            WHERE t.id = ?
        """, (tavolo_id,)).fetchone()
        if t and t["nome"] and not t["a_casa"]:
            pid = t["google_place_id"]
            if not pid and _google_conta(conn):
                corpo = {"textQuery": ((t["nome"] or "") + " " + (t["citta"] or "")).strip(),
                         "languageCode": "it", "maxResultCount": 1}
                if t["lat"] is not None and t["lng"] is not None:
                    corpo["locationBias"] = {"circle": {"center": {"latitude": float(t["lat"]),
                                                                    "longitude": float(t["lng"])}, "radius": 800.0}}
                d = _google_json("POST", "https://places.googleapis.com/v1/places:searchText", corpo, "places.id")
                if d and d.get("places"):
                    pid = d["places"][0].get("id")
                    if pid:
                        esegui(conn, "UPDATE locali SET google_place_id = ? WHERE id = ?", (pid, t["lid"]))
                        conn.commit()
            if pid and _google_conta(conn):
                d = _google_json("GET", "https://places.googleapis.com/v1/places/" + pid, None, "photos")
                foto = (d or {}).get("photos") or []
                if foto and foto[0].get("name") and _google_conta(conn):
                    m = _google_json("GET", "https://places.googleapis.com/v1/" + foto[0]["name"]
                                     + "/media?maxHeightPx=800&skipHttpRedirect=true")
                    if m and m.get("photoUri"):
                        autori = foto[0].get("authorAttributions") or []
                        risultato = {
                            "url": m["photoUri"],
                            "autore": autori[0].get("displayName", "") if autori else "",
                            "autore_url": autori[0].get("uri", "") if autori else "",
                        }
        conn.close()
    except Exception:
        risultato = None
    _CACHE_FOTO[tavolo_id] = (ora + 3000, risultato)
    return risultato


app.jinja_env.globals["foto_locale"] = _foto_locale


def _quota_inviti(conn, uid):
    if e_admin(conn, uid):
        return {"illimitata": True, "gratis": 999, "extra": 0, "totale": 999, "limite": 999}
    limite = prezzo_alx(conn, "inviti_settimana", 30)
    da = (adesso_it() - timedelta(days=7)).isoformat()
    usati = int(esegui(conn, "SELECT COUNT(*) AS n FROM inviti WHERE da_id = ? AND creato_il > ?",
                       (uid, da)).fetchone()["n"])
    r = esegui(conn, "SELECT COALESCE(inviti_extra, 0) AS e FROM utenti WHERE id = ?", (uid,)).fetchone()
    extra = int(r["e"]) if r else 0
    gratis = max(0, limite - usati)
    return {"illimitata": False, "gratis": gratis, "extra": extra, "totale": gratis + extra, "limite": limite}


def _candidati_invito(conn, tavolo, uid, scheda, genere, interesse, lingua, massimo=60):
    ora = adesso_it().isoformat()
    io = utente_per_id(conn, uid)
    miei = set_interessi((io["interessi"] if io else "") or "")
    sql = """
        SELECT u.id, u.nome, u.interessi, u.data_nascita, u.citta, u.foto_url, u.genere, u.lingue
        FROM utenti u
        WHERE u.id != ? AND COALESCE(u.sospeso, 0) = 0 AND COALESCE(u.in_pausa, 0) = 0
          AND u.id NOT IN (SELECT utente_id FROM iscrizioni WHERE tavolo_id = ?)
          AND u.id NOT IN (SELECT a_id FROM inviti WHERE tavolo_id = ?)
    """
    par = [uid, tavolo["id"], tavolo["id"]]
    if scheda == "preferiti":
        sql += """ AND u.id IN (
                SELECT amico_id FROM amici WHERE utente_id = ?
                UNION SELECT utente_id FROM amici WHERE amico_id = ?
                UNION SELECT salvato_id FROM preferiti_utenti WHERE utente_id = ?)"""
        par += [uid, uid, uid]
    else:
        citta = (tavolo["citta"] if scheda == "locale" else (io["citta"] if io else "")) or ""
        if not citta.strip():
            return []
        sql += " AND LOWER(TRIM(COALESCE(u.citta, ''))) = LOWER(TRIM(?))"
        par.append(citta)
    if tavolo["esclusivo"] and pagamento_attivo(conn):
        sql += " AND (COALESCE(u.premium, 0) = 1 OR COALESCE(u.premium_fino, '') > ?)"
        par.append(ora)
    sql += " LIMIT 500"
    righe = esegui(conn, sql, tuple(par)).fetchall()
    bloccati = relazioni_bloccate(conn, uid)
    risultato = []
    for r in righe:
        if r["id"] in bloccati:
            continue
        eta = eta_da(r["data_nascita"])
        if eta is None:
            continue
        if tavolo["eta_min"] is not None and eta < tavolo["eta_min"]:
            continue
        if tavolo["eta_max"] is not None and eta > tavolo["eta_max"]:
            continue
        if genere in ("donna", "uomo", "altro") and (r["genere"] or "") != genere:
            continue
        sue = set_interessi(r["interessi"] or "")
        if interesse and (set_interessi(interesse) - sue):
            continue
        if lingua and lingua not in (r["lingue"] or "").split(", "):
            continue
        risultato.append({"id": r["id"], "nome": r["nome"], "eta": eta, "citta": r["citta"] or "",
                          "foto_url": r["foto_url"], "in_comune": len(miei & sue)})
    risultato.sort(key=lambda x: (-x["in_comune"], x["nome"] or ""))
    return risultato[:massimo]


def _invia_invito(conn, tavolo, uid, a_id):
    if a_id == uid or a_id in relazioni_bloccate(conn, uid):
        return False, "Non puoi invitare questo utente."
    if e_iscritto(conn, tavolo["id"], a_id):
        return False, "Partecipa già al banchetto."
    if esegui(conn, "SELECT 1 AS ok FROM inviti WHERE tavolo_id = ? AND a_id = ?",
              (tavolo["id"], a_id)).fetchone():
        return False, "Hai già invitato questo utente."
    if not utente_per_id(conn, a_id):
        return False, "Utente non trovato."
    q = _quota_inviti(conn, uid)
    if not q["illimitata"] and q["totale"] <= 0:
        return False, "Hai finito gli inviti: puoi ottenerne altri."
    esegui(conn, "INSERT INTO inviti (tavolo_id, da_id, a_id, creato_il) VALUES (?, ?, ?, ?)",
           (tavolo["id"], uid, a_id, adesso_it().isoformat()))
    if not q["illimitata"] and q["gratis"] <= 0:
        esegui(conn, "UPDATE utenti SET inviti_extra = COALESCE(inviti_extra, 0) - 1 WHERE id = ?", (uid,))
    notifica(conn, a_id, "invito", tavolo["tema"],
             (session.get("utente_nome") or "Un utente") + " ti invita a «" + tavolo["tema"] + "»",
             url_for("dettaglio_tavolo", tavolo_id=tavolo["id"]), uid)
    return True, ""


def _tavolo_per_invito(conn, tavolo_id):
    t = esegui(conn, "SELECT id, tema, citta, organizzatore_id, eta_min, eta_max, esclusivo FROM tavoli WHERE id = ?",
               (tavolo_id,)).fetchone()
    if not t:
        conn.close()
        abort(404)
    if not email_verificata(conn, session["utente_id"]):
        conn.close()
        flash("Conferma la tua email per invitare altri utenti.")
        abort(redirect(url_for("home")))
    return t


@app.route("/tavolo/<int:tavolo_id>/invita")
@login_richiesto
def invita_utenti(tavolo_id):
    uid = session["utente_id"]
    conn = get_db()
    tavolo = _tavolo_per_invito(conn, tavolo_id)
    if not e_iscritto(conn, tavolo_id, uid):
        conn.close()
        flash("Puoi invitare altri utenti solo dopo aver preso posto.")
        return redirect(url_for("dettaglio_tavolo", tavolo_id=tavolo_id))
    scheda = request.args.get("scheda", "locale")
    if scheda not in ("locale", "me", "preferiti"):
        scheda = "locale"
    genere = request.args.get("genere", "")
    interesse = request.args.get("interesse", "")
    lingua = request.args.get("lingua", "")
    candidati = _candidati_invito(conn, tavolo, uid, scheda, genere, interesse, lingua)
    quota = _quota_inviti(conn, uid)
    prezzo = prezzo_alx(conn, "prezzo_pacchetto_inviti", 100)
    n_pacchetto = prezzo_alx(conn, "pacchetto_inviti_n", 20)
    conn.close()
    return render_template("invita.html", tavolo=tavolo, candidati=candidati, quota=quota, scheda=scheda,
                           genere=genere, interesse=interesse, lingua=lingua,
                           prezzo_pacchetto=prezzo, n_pacchetto=n_pacchetto)


@app.route("/tavolo/<int:tavolo_id>/invita/<int:utente>", methods=["POST"])
@login_richiesto
def invita_uno(tavolo_id, utente):
    uid = session["utente_id"]
    conn = get_db()
    tavolo = _tavolo_per_invito(conn, tavolo_id)
    if not e_iscritto(conn, tavolo_id, uid):
        conn.close()
        flash("Puoi invitare altri utenti solo dopo aver preso posto.")
        return redirect(url_for("dettaglio_tavolo", tavolo_id=tavolo_id))
    ok, msg = _invia_invito(conn, tavolo, uid, utente)
    if ok:
        conn.commit()
        flash("Invito inviato.")
    else:
        flash(msg)
    conn.close()
    return redirect(request.referrer or url_for("invita_utenti", tavolo_id=tavolo_id))


@app.route("/tavolo/<int:tavolo_id>/invita-rapidi", methods=["POST"])
@login_richiesto
def invita_rapidi(tavolo_id):
    uid = session["utente_id"]
    conn = get_db()
    tavolo = _tavolo_per_invito(conn, tavolo_id)
    if not e_iscritto(conn, tavolo_id, uid):
        conn.close()
        flash("Puoi invitare altri utenti solo dopo aver preso posto.")
        return redirect(url_for("dettaglio_tavolo", tavolo_id=tavolo_id))
    try:
        n = int(request.form.get("n", "10"))
    except ValueError:
        n = 10
    n = max(1, min(n, 50))
    scheda = request.form.get("scheda", "locale")
    if scheda not in ("locale", "me", "preferiti"):
        scheda = "locale"
    candidati = _candidati_invito(conn, tavolo, uid, scheda, request.form.get("genere", ""),
                                  request.form.get("interesse", ""), request.form.get("lingua", ""), massimo=n)
    inviati = 0
    for c in candidati:
        ok, msg = _invia_invito(conn, tavolo, uid, c["id"])
        if ok:
            inviati += 1
        elif "finito" in msg:
            break
    conn.commit()
    conn.close()
    if inviati:
        flash("Inviti inviati: %d." % inviati)
    else:
        flash("Nessun invito inviato: la lista è vuota o gli inviti sono finiti.")
    return redirect(request.referrer or url_for("invita_utenti", tavolo_id=tavolo_id))


@app.route("/inviti/acquista", methods=["POST"])
@login_richiesto
def inviti_acquista():
    uid = session["utente_id"]
    conn = get_db()
    prezzo = prezzo_alx(conn, "prezzo_pacchetto_inviti", 100)
    n = prezzo_alx(conn, "pacchetto_inviti_n", 20)
    ok, msg = spendi_alx(conn, uid, prezzo, "inviti")
    if ok:
        esegui(conn, "UPDATE utenti SET inviti_extra = COALESCE(inviti_extra, 0) + ? WHERE id = ?", (n, uid))
        conn.commit()
        flash("Hai ottenuto %d inviti." % n)
    else:
        flash(msg)
    conn.close()
    return redirect(request.referrer or url_for("home"))


ESCLUSI_FAB = {"nuovo_tavolo", "accedi", "registrati", "esci", "static"}

ENDPOINT_FAB = {
    "home", "mappa", "locali", "dettaglio_tavolo", "miei_tavoli", "preferiti", "amici",
    "elenco_messaggi", "profilo_utente", "pagina_premium", "impostazioni", "wallet",
    "invita_utenti", "notifiche", "match_pagina", "benvenuto",
}


@app.after_request
def pulsante_portafoglio(risposta):
    try:
        if (
            "utente_id" not in session
            or risposta.status_code != 200
            or risposta.mimetype != "text/html"
            or request.endpoint not in ENDPOINT_FAB
            or request.endpoint == "wallet"
        ):
            return risposta
        testo = risposta.get_data(as_text=True)
        if "</body>" not in testo or "fab-portafoglio" in testo:
            return risposta
        uid = session["utente_id"]
        conn = get_db()
        u = utente_per_id(conn, uid)
        admin = e_admin(conn, uid)
        r = esegui(conn, "SELECT saldo FROM wallet_alx WHERE utente_id = ?", (uid,)).fetchone()
        conn.close()
        cifra = None
        if admin:
            cifra = "∞"
        else:
            locale = int(r["saldo"] or 0) if r else 0
            cifra = str(locale)
        etichetta = '<img src="/static/icons/statere.svg" width="22" height="22" alt="" style="vertical-align:-5px;margin-right:6px">Portafoglio Stateri' + (" · " + cifra if cifra is not None else "")
        html = ('<a id="fab-portafoglio" href="' + url_for("wallet")
                + '" aria-label="Portafoglio Stateri" title="Portafoglio Stateri">' + etichetta + '</a>')
        risposta.set_data(testo.replace("</body>", html + "</body>", 1))
    except Exception:
        pass
    return risposta


@app.after_request
def pulsante_crea(risposta):
    try:
        if (
            "utente_id" not in session
            or risposta.status_code != 200
            or risposta.mimetype != "text/html"
            or request.endpoint in ESCLUSI_FAB
        ):
            return risposta
        testo = risposta.get_data(as_text=True)
        if "</body>" in testo and "fab-crea" not in testo:
            html = ('<a id="fab-crea" href="' + url_for("nuovo_tavolo")
                    + '" aria-label="Crea il tuo banchetto" title="Crea il tuo banchetto">+</a>')
            risposta.set_data(testo.replace("</body>", html + "</body>", 1))
    except Exception:
        pass
    return risposta


ICONE_BARRA = {
    "cerca": '<svg viewBox="0 0 24 24"><circle cx="11" cy="11" r="7"/><path d="M20 20l-4-4"/></svg>',
    "notifiche": '<svg viewBox="0 0 24 24"><path d="M6 17V11a6 6 0 0 1 12 0v6l2 2H4z"/><path d="M10 21a2 2 0 0 0 4 0"/></svg>',
    "crea": '<svg viewBox="0 0 24 24"><path d="M12 5v14M5 12h14"/></svg>',
    "chat": '<svg viewBox="0 0 24 24"><path d="M4 5h16v11H9l-5 4z"/><path d="M8.5 10.5h.01M12 10.5h.01M15.5 10.5h.01"/></svg>',
    "miei": '<svg viewBox="0 0 24 24"><rect x="4" y="5" width="16" height="15" rx="2"/><path d="M4 10h16M9 3v4M15 3v4"/></svg>',
    "profilo": '<svg viewBox="0 0 24 24"><circle cx="12" cy="8" r="4"/><path d="M4 21c0-4.4 3.6-7 8-7s8 2.6 8 7"/></svg>',
}
ESCLUSI_BARRA = {None, "static", "service_worker", "accedi", "registrati", "esci",
                 "verifica_email_pagina", "reinvia_verifica", "google_accedi"}


@app.after_request
def popup_premium(risposta):
    try:
        uid = session.get("utente_id")
        if (not uid or request.endpoint != "home" or risposta.status_code != 200
                or risposta.mimetype != "text/html" or request.cookies.get("pp_chiuso")):
            return risposta
        testo = risposta.get_data(as_text=True)
        if "</body>" not in testo or "popup-premium" in testo:
            return risposta
        conn = get_db()
        if not pagamento_attivo(conn) or e_premium(conn, uid):
            conn.close()
            return risposta
        n = conta(conn, "iscrizioni", "utente_id = ?", (uid,))
        costo = prezzo_alx(conn, "prezzo_premium_mensile", 1000)
        conn.close()
        if n < 2:
            return risposta
        html = ('<div id="popup-premium" role="dialog" aria-modal="true"><div class="pp-box">'
                '<button type="button" class="pp-x" aria-label="Chiudi" onclick="ppChiudi()">✕</button>'
                '<h2>Vuoi vivere più banchetti? 🍷</h2>'
                '<div class="pp-offerta"><span class="pp-tag">Premium</span>'
                '<p>Passa a <b>Premium</b> e vivi più banchetti, con più vantaggi.</p></div>'
                '<a class="pp-btn" href="' + url_for("pagina_premium") + '">Continua · ' + str(costo) + ' stateri al mese</a>'
                '<p class="pp-nota">Si paga con i tuoi stateri. Puoi chiudere questa finestra e deciderlo quando vuoi.</p>'
                '</div></div>'
                '<script>function ppChiudi(){document.cookie="pp_chiuso=1;path=/;max-age=604800;SameSite=Lax";'
                'var e=document.getElementById("popup-premium");if(e)e.remove();}</script>')
        risposta.set_data(testo.replace("</body>", html + "</body>", 1))
    except Exception:
        pass
    return risposta


@app.after_request
def barra_in_basso(risposta):
    try:
        uid = session.get("utente_id")
        if (not uid or risposta.status_code != 200 or risposta.mimetype != "text/html"
                or request.endpoint in ESCLUSI_BARRA):
            return risposta
        testo = risposta.get_data(as_text=True)
        if "</body>" not in testo or "barra-in-basso" in testo:
            return risposta
        conn = get_db()
        n_not = esegui(conn, "SELECT COUNT(*) AS n FROM notifiche WHERE utente_id = ? AND letta = 0", (uid,)).fetchone()["n"]
        n_msg = esegui(conn, "SELECT COUNT(*) AS n FROM messaggi_privati WHERE a_utente = ? AND letto = 0", (uid,)).fetchone()["n"]
        conn.close()
        ep = request.endpoint
        mio = ep in ("modifica_profilo", "impostazioni") or (
            ep == "profilo_utente" and (request.view_args or {}).get("utente_id") == uid)
        attivo = {
            "cerca": ep in ("home", "mappa", "locali"),
            "miei": ep == "miei_tavoli",
            "notifiche": ep == "notifiche",
            "crea": ep == "nuovo_tavolo",
            "chat": ep == "elenco_messaggi",
            "profilo": mio,
        }

        def tasto(chiave, url, nome, n=0, extra=""):
            badge = ""
            if n:
                badge = '<span class="bb-n">' + (str(n) if n < 100 else "99+") + "</span>"
            return ('<a class="bb-t' + extra + (" attivo" if attivo[chiave] else "") + '" href="' + url
                    + '" aria-label="' + nome + '" title="' + nome + '">' + ICONE_BARRA[chiave] + badge + "</a>")

        html = ('<nav id="barra-in-basso">'
                + tasto("cerca", url_for("home"), "Cerca banchetti")
                + tasto("miei", url_for("miei_tavoli"), "I miei banchetti")
                + tasto("notifiche", url_for("notifiche"), "Notifiche", n_not)
                + tasto("crea", url_for("nuovo_tavolo"), "Crea un banchetto", 0, " bb-plus")
                + tasto("chat", url_for("elenco_messaggi"), "Chat", n_msg)
                + tasto("profilo", url_for("profilo_utente", utente_id=uid), "Il tuo profilo")
                + "</nav>")
        risposta.set_data(testo.replace("</body>", html + "</body>", 1))
    except Exception:
        pass
    return risposta


BONUS_BENVENUTO_ALX = 100


def _punti_notifiche(conn, uid):
    if not esegui(conn, "SELECT 1 AS ok FROM push_iscrizioni WHERE utente_id = ?", (uid,)).fetchone():
        return 0
    u = esegui(conn, "SELECT COALESCE(notif_tavoli, 1) AS t, COALESCE(notif_promemoria, 1) AS p FROM utenti WHERE id = ?",
               (uid,)).fetchone()
    return 1 + (1 if u and int(u["t"]) == 1 else 0) + (1 if u and int(u["p"]) == 1 else 0)


def _importo_bonus(giorni_di_fila, punti=3):
    g = int(giorni_di_fila)
    if punti <= 0:
        return 0
    if g % 30 == 0:
        return punti + 50
    if g % 7 == 0:
        return punti + 10
    return punti


def _calcolo_bonus(ultimo, streak, punti=3):
    oggi = adesso_it().date().isoformat()
    ieri = (adesso_it().date() - timedelta(days=1)).isoformat()
    if not ultimo:
        return {"importo": BONUS_BENVENUTO_ALX, "giorno": 1, "benvenuto": True, "gia": False, "punti": punti}
    if ultimo == oggi:
        return {"importo": 0, "giorno": int(streak or 1), "benvenuto": False, "gia": True, "punti": punti}
    giorno = int(streak or 0) + 1 if ultimo == ieri else 1
    return {"importo": _importo_bonus(giorno, punti), "giorno": giorno, "benvenuto": False, "gia": False, "punti": punti}


def _bonus_utente(conn, uid):
    u = esegui(conn, "SELECT ultimo_bonus, streak_bonus, foto_url FROM utenti WHERE id = ?", (uid,)).fetchone()
    if not u or not (u["foto_url"] or "").strip() or not email_verificata(conn, uid):
        return None
    return _calcolo_bonus(u["ultimo_bonus"], u["streak_bonus"], _punti_notifiche(conn, uid))


@app.route("/bonus/riscatta", methods=["POST"])
@login_richiesto
def bonus_riscatta():
    uid = session["utente_id"]
    conn = get_db()
    st = _bonus_utente(conn, uid)
    if not st:
        conn.close()
        return jsonify({"ok": False, "messaggio": "Conferma l'email e aggiungi la foto del profilo per ricevere il regalo."})
    if st["gia"]:
        conn.close()
        return jsonify({"ok": False, "messaggio": "Hai già brindato oggi: torna domani!"})
    if st["importo"] <= 0:
        conn.close()
        return jsonify({"ok": False, "messaggio": "Attiva le notifiche per ricevere gli stateri del giorno."})
    oggi = adesso_it().date().isoformat()
    cur = esegui(conn, "UPDATE utenti SET ultimo_bonus = ?, streak_bonus = ? WHERE id = ? AND (ultimo_bonus IS NULL OR ultimo_bonus != ?)",
                 (oggi, st["giorno"], uid, oggi))
    if getattr(cur, "rowcount", 1) != 1:
        conn.rollback()
        conn.close()
        return jsonify({"ok": False, "messaggio": "Hai già brindato oggi: torna domani!"})
    if esegui(conn, "SELECT 1 AS ok FROM wallet_alx WHERE utente_id = ?", (uid,)).fetchone():
        esegui(conn, "UPDATE wallet_alx SET saldo = saldo + ? WHERE utente_id = ?", (st["importo"], uid))
    else:
        esegui(conn, "INSERT INTO wallet_alx (utente_id, saldo, creato_il) VALUES (?, ?, ?)",
               (uid, st["importo"], adesso_it().isoformat()))
    esegui(conn, "INSERT INTO wallet_alx_mov (utente_id, tipo, importo, creato_il) VALUES (?, 'regalo', ?, ?)",
           (uid, st["importo"], adesso_it().isoformat()))
    _nuovo_lotto(conn, uid, st["importo"], "regalo")
    conn.commit()
    conn.close()
    return jsonify({"ok": True, "importo": st["importo"], "giorno": st["giorno"],
                    "prossimo": _importo_bonus(st["giorno"] + 1, st["punti"])})


HTML_BACCO = """<style>
#brindisi-bacco{position:fixed;inset:0;z-index:200;background:rgba(13,42,120,.88);display:flex;align-items:center;justify-content:center;padding:16px;overflow-y:auto}
#brindisi-bacco .bb-card{width:100%;max-width:380px;background:#ecdfb7;border:3px solid #c8971f;border-radius:18px;padding:18px 18px 22px;text-align:center;color:#0d2a78;box-shadow:0 8px 30px rgba(0,0,0,.5)}
#brindisi-bacco h2{margin:6px 0 4px;font-size:1.5rem;background:linear-gradient(135deg,#ffd04d,#c8971f,#ffd04d);-webkit-background-clip:text;background-clip:text;color:transparent}
#brindisi-bacco .bb-testo{margin:0 0 14px;line-height:1.35}
#brindisi-bacco .bb-dopo{display:block;margin:10px auto 0;background:none;border:0;color:#0d2a78;text-decoration:underline;font:inherit;cursor:pointer}
#brindisi-bacco #bb-esito{margin:12px 0 0;font-weight:700}
.bb-braccio{transform-origin:128px 146px;animation:bbBrindisi 2.6s ease-in-out infinite}
@keyframes bbBrindisi{0%,100%{transform:rotate(-8deg)}50%{transform:rotate(10deg)}}
.bb-corpo{transform-origin:100px 230px;animation:bbRespiro 3.2s ease-in-out infinite}
@keyframes bbRespiro{0%,100%{transform:scaleY(1)}50%{transform:scaleY(1.015)}}
.bb-sc path{transform-box:fill-box;transform-origin:center;animation:bbScint 1.8s ease-in-out infinite}
.bb-sc.s2 path{animation-delay:.6s}
.bb-sc.s3 path{animation-delay:1.2s}
@keyframes bbScint{0%,100%{opacity:0;transform:scale(.3)}50%{opacity:1;transform:scale(1)}}
@media (prefers-reduced-motion:reduce){.bb-braccio,.bb-corpo,.bb-sc path{animation:none}}
</style>
<div id="brindisi-bacco" role="dialog" aria-label="Brindisi quotidiano"><div class="bb-card">
<svg viewBox="0 0 200 230" width="150" height="172" aria-hidden="true">
<g class="bb-corpo">
<path d="M72 78 C66 120 70 140 84 150 L116 150 C130 140 134 120 128 78 Z" fill="#4a2c1a"/>
<path d="M58 230 C56 170 70 140 100 136 C130 140 144 170 142 230 Z" fill="#fffdf6" stroke="#c8971f" stroke-width="2"/>
<path d="M76 140 C92 160 112 190 130 230" stroke="#7a1f5c" stroke-width="9" fill="none" stroke-linecap="round"/>
<rect x="92" y="108" width="16" height="30" rx="7" fill="#f2c9a0"/>
<ellipse cx="100" cy="88" rx="25" ry="28" fill="#f2c9a0"/>
<path d="M75 82 C80 58 120 56 125 82 C115 70 92 68 75 82 Z" fill="#4a2c1a"/>
<circle cx="91" cy="90" r="2.6" fill="#2b1a10"/><circle cx="109" cy="90" r="2.6" fill="#2b1a10"/>
<circle cx="83" cy="99" r="4" fill="#f4a6a0" opacity=".55"/><circle cx="117" cy="99" r="4" fill="#f4a6a0" opacity=".55"/>
<path d="M91 101 Q100 110 109 101" stroke="#b23a48" stroke-width="3" fill="none" stroke-linecap="round"/>
<g fill="#3f8f3a"><ellipse cx="78" cy="64" rx="9" ry="5" transform="rotate(-35 78 64)"/><ellipse cx="92" cy="57" rx="9" ry="5" transform="rotate(-10 92 57)"/><ellipse cx="108" cy="57" rx="9" ry="5" transform="rotate(10 108 57)"/><ellipse cx="122" cy="64" rx="9" ry="5" transform="rotate(35 122 64)"/></g>
<g fill="#6b2d8f"><circle cx="95" cy="54" r="5"/><circle cx="105" cy="54" r="5"/><circle cx="100" cy="61" r="5"/></g>
<path d="M72 146 C62 166 62 184 70 198" stroke="#f2c9a0" stroke-width="12" fill="none" stroke-linecap="round"/>
</g>
<g class="bb-braccio">
<path d="M128 146 L158 100" stroke="#f2c9a0" stroke-width="12" stroke-linecap="round" fill="none"/>
<path d="M146 62 L174 62 C174 82 168 90 160 90 C152 90 146 82 146 62 Z" fill="#ffd04d" stroke="#c8971f" stroke-width="2"/>
<path d="M148 68 L172 68 C171 80 167 86 160 86 C153 86 149 80 148 68 Z" fill="#7a1f5c"/>
<rect x="158" y="90" width="4" height="12" fill="#c8971f"/>
<ellipse cx="160" cy="104" rx="10" ry="3" fill="#c8971f"/>
<circle cx="159" cy="98" r="6.5" fill="#f2c9a0"/>
</g>
<g class="bb-sc" transform="translate(182 48)"><path d="M0 -6 L1.6 -1.6 L6 0 L1.6 1.6 L0 6 L-1.6 1.6 L-6 0 L-1.6 -1.6Z" fill="#ffd04d"/></g>
<g class="bb-sc s2" transform="translate(138 46)"><path d="M0 -6 L1.6 -1.6 L6 0 L1.6 1.6 L0 6 L-1.6 1.6 L-6 0 L-1.6 -1.6Z" fill="#ffd04d"/></g>
<g class="bb-sc s3" transform="translate(188 84)"><path d="M0 -6 L1.6 -1.6 L6 0 L1.6 1.6 L0 6 L-1.6 1.6 L-6 0 L-1.6 -1.6Z" fill="#ffd04d"/></g>
</svg>
<h2>__TITOLO__</h2>
<p class="bb-testo">__TESTO__</p>
<button type="button" id="bb-ok" class="btn-nuovo">🍷 Riscatta __IMPORTO__ stateri</button>
<button type="button" id="bb-dopo" class="bb-dopo">Più tardi</button>
<p id="bb-esito"></p>
</div></div>
<script>
(function () {
    var b = document.getElementById("brindisi-bacco");
    if (!b) return;
    var ok = document.getElementById("bb-ok"), es = document.getElementById("bb-esito"), dopo = document.getElementById("bb-dopo");
    dopo.onclick = function () { b.style.display = "none"; };
    ok.onclick = function () {
        ok.disabled = true;
        fetch("/bonus/riscatta", {method: "POST", credentials: "same-origin"})
            .then(function (r) { return r.json(); })
            .then(function (d) {
                if (d.ok) {
                    es.textContent = "🎉 +" + d.importo + " stateri nel tuo Portafoglio Stateri. Domani ne ricevi " + d.prossimo + "!";
                    ok.style.display = "none";
                    dopo.textContent = "Chiudi";
                } else {
                    es.textContent = d.messaggio || "Non disponibile.";
                    ok.disabled = false;
                }
            })
            .catch(function () { es.textContent = "Errore di connessione."; ok.disabled = false; });
    };
})();
</script>"""


@app.after_request
def banner_brindisi(risposta):
    try:
        if ("utente_id" not in session or risposta.status_code != 200
                or risposta.mimetype != "text/html" or request.endpoint != "home"):
            return risposta
        testo = risposta.get_data(as_text=True)
        if "</body>" not in testo or "brindisi-bacco" in testo:
            return risposta
        conn = get_db()
        st = _bonus_utente(conn, session["utente_id"])
        conn.close()
        if not st or st["gia"] or st["importo"] <= 0:
            return risposta
        if st["benvenuto"]:
            titolo = "Benvenuto al simposio!"
            msg = "Bacco ti accoglie con %d stateri in regalo: li spendi su Symposium per inviti e banchetti speciali." % st["importo"]
        else:
            titolo = "Brindisi del giorno!"
            msg = "Giorno %d di fila: alza il calice e ritira i tuoi stateri in regalo. Se salti un giorno, si riparte da capo." % st["giorno"]
        html = (HTML_BACCO.replace("__TITOLO__", titolo).replace("__TESTO__", msg)
                .replace("__IMPORTO__", str(st["importo"])))
        risposta.set_data(testo.replace("</body>", html + "</body>", 1))
    except Exception:
        pass
    return risposta


def _riservati(conn, tavolo_id, escludi_uid=0):
    r = esegui(conn, """
        SELECT COUNT(*) AS n FROM cerchio_posti
        WHERE tavolo_id = ? AND stato = 'attesa' AND scade_il > ? AND utente_id != ?
          AND utente_id NOT IN (SELECT utente_id FROM iscrizioni WHERE tavolo_id = ?)
    """, (tavolo_id, adesso_it().isoformat(), escludi_uid, tavolo_id)).fetchone()
    base = int(r["n"]) if r else 0
    o = esegui(conn, """
        SELECT COUNT(*) AS n FROM ospiti_tavolo o
        WHERE o.tavolo_id = ? AND o.utente_id IN (SELECT utente_id FROM iscrizioni WHERE tavolo_id = o.tavolo_id)
    """, (tavolo_id,)).fetchone()
    return base + (int(o["n"]) if o else 0)


def _cerchio_di(tavolo_id):
    uid = session.get("utente_id")
    try:
        conn = get_db()
        t = esegui(conn, """
            SELECT t.cerchio_id, c.nome FROM tavoli t LEFT JOIN cerchi c ON c.id = t.cerchio_id
            WHERE t.id = ?
        """, (tavolo_id,)).fetchone()
        if not t or not t["cerchio_id"]:
            conn.close()
            return None
        res = {"nome": t["nome"] or "", "riservati": _riservati(conn, tavolo_id), "mio_stato": None, "scade": ""}
        if uid:
            if e_iscritto(conn, tavolo_id, uid):
                res["mio_stato"] = "confermato"
            else:
                m = esegui(conn, "SELECT stato, scade_il FROM cerchio_posti WHERE tavolo_id = ? AND utente_id = ?",
                           (tavolo_id, uid)).fetchone()
                if m:
                    res["mio_stato"] = m["stato"]
                    if m["stato"] == "attesa" and m["scade_il"]:
                        if m["scade_il"] <= adesso_it().isoformat():
                            res["mio_stato"] = "scaduto"
                        else:
                            res["scade"] = datetime.fromisoformat(m["scade_il"]).strftime("%d/%m alle %H:%M")
        conn.close()
        return res
    except Exception:
        return None


app.jinja_env.globals["cerchio_di"] = _cerchio_di


def _crea_posti_cerchio(conn, cerchio_id, tavolo_id, uid, tema, posti):
    ok = esegui(conn, "SELECT 1 AS ok FROM cerchio_membri WHERE cerchio_id = ? AND utente_id = ? AND stato = 'accettato'",
                (cerchio_id, uid)).fetchone()
    c = esegui(conn, "SELECT nome FROM cerchi WHERE id = ?", (cerchio_id,)).fetchone()
    if not ok or not c:
        return
    esegui(conn, "UPDATE tavoli SET cerchio_id = ? WHERE id = ?", (cerchio_id, tavolo_id))
    membri = esegui(conn, """
        SELECT utente_id FROM cerchio_membri
        WHERE cerchio_id = ? AND stato = 'accettato' AND utente_id != ? ORDER BY id
    """, (cerchio_id, uid)).fetchall()
    scade = (adesso_it() + timedelta(hours=48)).isoformat()
    for m in membri[:max(0, int(posti) - 1)]:
        esegui(conn, "INSERT INTO cerchio_posti (tavolo_id, utente_id, stato, scade_il) VALUES (?, ?, 'attesa', ?)",
               (tavolo_id, m["utente_id"], scade))
        notifica(conn, m["utente_id"], "cerchio", tema,
                 (session.get("utente_nome") or "Un amico") + " ha creato un banchetto per il cerchio «" + c["nome"]
                 + "»: hai un posto riservato per 48 ore",
                 url_for("dettaglio_tavolo", tavolo_id=tavolo_id), uid)


def _membro_accettato(conn, cerchio_id, uid):
    return esegui(conn, "SELECT 1 AS ok FROM cerchio_membri WHERE cerchio_id = ? AND utente_id = ? AND stato = 'accettato'",
                  (cerchio_id, uid)).fetchone() is not None


@app.route("/cerchi")
@login_richiesto
def cerchi():
    uid = session["utente_id"]
    conn = get_db()
    mie = esegui(conn, """
        SELECT c.id, c.nome,
               (SELECT COUNT(*) FROM cerchio_membri x WHERE x.cerchio_id = c.id AND x.stato = 'accettato') AS membri
        FROM cerchi c JOIN cerchio_membri m ON m.cerchio_id = c.id
        WHERE m.utente_id = ? AND m.stato = 'accettato' ORDER BY c.id DESC
    """, (uid,)).fetchall()
    inviti = esegui(conn, """
        SELECT c.id, c.nome, u.nome AS da
        FROM cerchio_membri m JOIN cerchi c ON c.id = m.cerchio_id JOIN utenti u ON u.id = c.creatore_id
        WHERE m.utente_id = ? AND m.stato = 'invitato'
    """, (uid,)).fetchall()
    conn.close()
    return render_template("cerchi.html", mie=mie, inviti=inviti)


@app.route("/cerchi/nuovo", methods=["POST"])
@login_richiesto
def cerchio_nuovo():
    uid = session["utente_id"]
    nome = request.form.get("nome", "").strip()[:60]
    if not nome:
        flash("Dai un nome al cerchio.")
        return redirect(url_for("cerchi"))
    conn = get_db()
    n = int(esegui(conn, "SELECT COUNT(*) AS n FROM cerchi WHERE creatore_id = ?", (uid,)).fetchone()["n"])
    if n >= 3:
        conn.close()
        flash("Puoi creare al massimo 3 cerchi.")
        return redirect(url_for("cerchi"))
    cid = inserisci(conn, "INSERT INTO cerchi (nome, creatore_id, creato_il) VALUES (?, ?, ?)",
                    (nome, uid, adesso_it().isoformat()))
    esegui(conn, "INSERT INTO cerchio_membri (cerchio_id, utente_id, stato) VALUES (?, ?, 'accettato')", (cid, uid))
    conn.commit()
    conn.close()
    return redirect(url_for("cerchio_dettaglio", cerchio_id=cid))


@app.route("/cerchio/<int:cerchio_id>")
@login_richiesto
def cerchio_dettaglio(cerchio_id):
    uid = session["utente_id"]
    conn = get_db()
    c = esegui(conn, """
        SELECT id, nome, creatore_id, modello_tema, modello_tipologia, modello_locale, modello_citta,
               modello_posti, modello_eta_min, modello_eta_max, modello_quando
        FROM cerchi WHERE id = ?
    """, (cerchio_id,)).fetchone()
    if not c or not _membro_accettato(conn, cerchio_id, uid):
        conn.close()
        abort(404)
    membri = esegui(conn, """
        SELECT u.id, u.nome, u.foto_url, m.stato
        FROM cerchio_membri m JOIN utenti u ON u.id = m.utente_id
        WHERE m.cerchio_id = ? ORDER BY m.id
    """, (cerchio_id,)).fetchall()
    amici_liberi = []
    if c["creatore_id"] == uid:
        amici_liberi = esegui(conn, """
            SELECT u.id, u.nome FROM amici a JOIN utenti u ON u.id = a.amico_id
            WHERE a.utente_id = ? AND u.id NOT IN (SELECT utente_id FROM cerchio_membri WHERE cerchio_id = ?)
            ORDER BY u.nome
        """, (uid, cerchio_id)).fetchall()
    conn.close()
    link_crea = url_for("nuovo_tavolo", cerchio=c["id"], tipologia=c["modello_tipologia"] or None,
                        posti=c["modello_posti"], eta_min=c["modello_eta_min"], eta_max=c["modello_eta_max"],
                        tema=c["modello_tema"] or None, locale=c["modello_locale"] or None,
                        citta=c["modello_citta"] or None)
    return render_template("cerchio.html", c=c, membri=membri, amici_liberi=amici_liberi,
                           sono_creatore=(c["creatore_id"] == uid), link_crea=link_crea)


@app.route("/cerchio/<int:cerchio_id>/invita/<int:utente>", methods=["POST"])
@login_richiesto
def cerchio_invita(cerchio_id, utente):
    uid = session["utente_id"]
    conn = get_db()
    c = esegui(conn, "SELECT nome, creatore_id FROM cerchi WHERE id = ?", (cerchio_id,)).fetchone()
    if not c or c["creatore_id"] != uid:
        conn.close()
        abort(403)
    amico = esegui(conn, "SELECT 1 AS ok FROM amici WHERE utente_id = ? AND amico_id = ?", (uid, utente)).fetchone()
    gia = esegui(conn, "SELECT 1 AS ok FROM cerchio_membri WHERE cerchio_id = ? AND utente_id = ?",
                 (cerchio_id, utente)).fetchone()
    n = int(esegui(conn, "SELECT COUNT(*) AS n FROM cerchio_membri WHERE cerchio_id = ?", (cerchio_id,)).fetchone()["n"])
    if not amico:
        flash("Puoi invitare solo i tuoi amici.")
    elif gia:
        flash("È già nel cerchio o ha già un invito.")
    elif n >= 10:
        flash("Il cerchio può avere al massimo 10 membri.")
    else:
        esegui(conn, "INSERT INTO cerchio_membri (cerchio_id, utente_id, stato) VALUES (?, ?, 'invitato')",
               (cerchio_id, utente))
        notifica(conn, utente, "cerchio", c["nome"],
                 (session.get("utente_nome") or "Un amico") + " ti invita nel cerchio magico «" + c["nome"] + "»",
                 url_for("cerchi"), uid)
        conn.commit()
        flash("Invito inviato.")
    conn.close()
    return redirect(url_for("cerchio_dettaglio", cerchio_id=cerchio_id))


@app.route("/cerchio/<int:cerchio_id>/risposta", methods=["POST"])
@login_richiesto
def cerchio_risposta(cerchio_id):
    uid = session["utente_id"]
    azione = request.form.get("azione", "")
    conn = get_db()
    r = esegui(conn, "SELECT stato FROM cerchio_membri WHERE cerchio_id = ? AND utente_id = ?",
               (cerchio_id, uid)).fetchone()
    if r and r["stato"] == "invitato":
        if azione == "accetta":
            esegui(conn, "UPDATE cerchio_membri SET stato = 'accettato' WHERE cerchio_id = ? AND utente_id = ?",
                   (cerchio_id, uid))
            flash("Sei entrato nel cerchio.")
        else:
            esegui(conn, "DELETE FROM cerchio_membri WHERE cerchio_id = ? AND utente_id = ?", (cerchio_id, uid))
            flash("Invito rifiutato.")
        conn.commit()
    conn.close()
    return redirect(url_for("cerchi"))


@app.route("/cerchio/<int:cerchio_id>/modello", methods=["POST"])
@login_richiesto
def cerchio_modello(cerchio_id):
    uid = session["utente_id"]
    conn = get_db()
    c = esegui(conn, "SELECT creatore_id FROM cerchi WHERE id = ?", (cerchio_id,)).fetchone()
    if not c or c["creatore_id"] != uid:
        conn.close()
        abort(403)
    tip = request.form.get("tipologia", "")
    if tip not in TIPOLOGIE_PER_SLUG:
        tip = ""

    def numero(campo, minimo, massimo, predefinito):
        try:
            v = int(request.form.get(campo, ""))
        except ValueError:
            return predefinito
        return v if minimo <= v <= massimo else predefinito

    posti = numero("posti", 2, 20, 8)
    emin = numero("eta_min", 18, 99, 18)
    emax = numero("eta_max", 18, 99, 65)
    if emin > emax:
        emin, emax = 18, 65
    esegui(conn, """
        UPDATE cerchi SET modello_tema = ?, modello_tipologia = ?, modello_locale = ?, modello_citta = ?,
                          modello_posti = ?, modello_eta_min = ?, modello_eta_max = ?, modello_quando = ?
        WHERE id = ?
    """, (request.form.get("tema", "").strip()[:120], tip, request.form.get("locale", "").strip()[:120],
          request.form.get("citta", "").strip()[:80], posti, emin, emax,
          request.form.get("quando", "").strip()[:120], cerchio_id))
    conn.commit()
    conn.close()
    flash("Modello salvato.")
    return redirect(url_for("cerchio_dettaglio", cerchio_id=cerchio_id))


@app.route("/cerchio/<int:cerchio_id>/esci", methods=["POST"])
@login_richiesto
def cerchio_esci(cerchio_id):
    uid = session["utente_id"]
    conn = get_db()
    c = esegui(conn, "SELECT creatore_id FROM cerchi WHERE id = ?", (cerchio_id,)).fetchone()
    if c and c["creatore_id"] != uid:
        esegui(conn, "DELETE FROM cerchio_membri WHERE cerchio_id = ? AND utente_id = ?", (cerchio_id, uid))
        conn.commit()
        flash("Sei uscito dal cerchio.")
    conn.close()
    return redirect(url_for("cerchi"))


@app.route("/tavolo/<int:tavolo_id>/cerchio/<azione>", methods=["POST"])
@login_richiesto
def cerchio_posto(tavolo_id, azione):
    uid = session["utente_id"]
    conn = get_db()
    r = esegui(conn, "SELECT stato FROM cerchio_posti WHERE tavolo_id = ? AND utente_id = ?", (tavolo_id, uid)).fetchone()
    if not r or r["stato"] != "attesa" or azione not in ("conferma", "rifiuta"):
        conn.close()
        flash("Non hai un posto riservato da confermare.")
        return redirect(url_for("dettaglio_tavolo", tavolo_id=tavolo_id))
    if azione == "rifiuta":
        esegui(conn, "UPDATE cerchio_posti SET stato = 'rifiutato' WHERE tavolo_id = ? AND utente_id = ?", (tavolo_id, uid))
        conn.commit()
        conn.close()
        flash("Il tuo posto è tornato libero.")
        return redirect(url_for("dettaglio_tavolo", tavolo_id=tavolo_id))
    t = esegui(conn, "SELECT posti_totali, organizzatore_id, tema FROM tavoli WHERE id = ?", (tavolo_id,)).fetchone()
    if not t:
        conn.close()
        abort(404)
    iscritti = int(esegui(conn, "SELECT COUNT(*) AS n FROM iscrizioni WHERE tavolo_id = ?", (tavolo_id,)).fetchone()["n"])
    if iscritti + _riservati(conn, tavolo_id, uid) >= t["posti_totali"] and not e_iscritto(conn, tavolo_id, uid):
        conn.close()
        flash("Il banchetto è completo.")
        return redirect(url_for("dettaglio_tavolo", tavolo_id=tavolo_id))
    if not e_iscritto(conn, tavolo_id, uid):
        esegui(conn, "INSERT INTO iscrizioni (tavolo_id, utente_id, iscritto_il) VALUES (?, ?, ?)",
               (tavolo_id, uid, datetime.now().isoformat()))
    esegui(conn, "UPDATE cerchio_posti SET stato = 'confermato' WHERE tavolo_id = ? AND utente_id = ?", (tavolo_id, uid))
    if t["organizzatore_id"] != uid:
        notifica(conn, t["organizzatore_id"], "iscrizione", t["tema"],
                 (session.get("utente_nome") or "Un membro") + " ha confermato il posto del cerchio",
                 url_for("dettaglio_tavolo", tavolo_id=tavolo_id), uid)
    conn.commit()
    conn.close()
    flash("Posto confermato.")
    return redirect(url_for("dettaglio_tavolo", tavolo_id=tavolo_id))


def email_verificata(conn, uid):
    r = esegui(conn, "SELECT email_verificata FROM utenti WHERE id = ?", (uid,)).fetchone()
    return (not r) or r["email_verificata"] is None or int(r["email_verificata"]) == 1


def _invia_verifica(conn, uid, nome, email):
    import hashlib
    import secrets
    ora = adesso_it()
    recenti = esegui(conn, "SELECT COUNT(*) AS n FROM verifica_email WHERE utente_id = ? AND creato_il > ?",
                     (uid, (ora - timedelta(hours=1)).isoformat())).fetchone()["n"]
    if int(recenti) >= 3:
        return False
    token = secrets.token_urlsafe(32)
    esegui(conn, "INSERT INTO verifica_email (utente_id, token_hash, scade_il, usato, creato_il) VALUES (?, ?, ?, 0, ?)",
           (uid, hashlib.sha256(token.encode()).hexdigest(), (ora + timedelta(hours=24)).isoformat(), ora.isoformat()))
    conn.commit()
    base = request.url_root.rstrip("/")
    if base.startswith("http://") and "localhost" not in base and "127.0.0.1" not in base:
        base = "https://" + base[len("http://"):]
    link = base + "/verifica-email/" + token
    pulito = (nome or "").replace("<", "").replace(">", "")
    html = (
        "<div style='background:#143b8f;padding:28px 14px;font-family:Georgia,serif;'>"
        "<div style='max-width:520px;margin:0 auto;background:#ecdfb7;border:2px solid #c8971f;border-radius:14px;padding:24px;color:#0f2468;'>"
        "<h2 style='margin-top:0;letter-spacing:2px;'>SYMPOSIUM</h2>"
        "<p>Ciao " + pulito + ", benvenuto! Conferma il tuo indirizzo email per creare banchetti e invitare gli amici.</p>"
        "<p><a href='" + link + "' style='display:inline-block;background:#0d2a78;color:#ffe27a;padding:10px 18px;border-radius:8px;text-decoration:none;font-weight:bold;'>Conferma la mia email</a></p>"
        "<p style='font-size:13px;'>Il link vale 24 ore. Se non ti sei registrato tu, ignora questa email.</p>"
        "</div></div>"
    )
    api_alexandria("POST", "/symposium/invia-email",
                   {"destinatario": email, "oggetto": "Symposium: conferma la tua email", "html": html},
                   con_chiave=True)
    return True


@app.route("/verifica-email/<token>")
def verifica_email_pagina(token):
    import hashlib
    th = hashlib.sha256(token.encode()).hexdigest()
    conn = get_db()
    r = esegui(conn, "SELECT id, utente_id, scade_il, usato FROM verifica_email WHERE token_hash = ?", (th,)).fetchone()
    if (not r) or r["usato"] or (not r["scade_il"]) or r["scade_il"] <= adesso_it().isoformat():
        conn.close()
        flash("Il link non è valido o è scaduto: puoi chiederne uno nuovo dall'avviso in alto.")
        return redirect(url_for("home"))
    esegui(conn, "UPDATE utenti SET email_verificata = 1 WHERE id = ?", (r["utente_id"],))
    esegui(conn, "UPDATE verifica_email SET usato = 1 WHERE utente_id = ?", (r["utente_id"],))
    _m = esegui(conn, "SELECT invitato_da FROM utenti WHERE id = ?", (r["utente_id"],)).fetchone()
    if _m and _m["invitato_da"]:
        _premio_invito(conn, r["utente_id"], _m["invitato_da"])
    conn.commit()
    conn.close()
    flash("Email confermata: grazie!")
    return redirect(url_for("home"))


@app.route("/reinvia-verifica", methods=["POST"])
@login_richiesto
def reinvia_verifica():
    conn = get_db()
    u = esegui(conn, "SELECT id, nome, email FROM utenti WHERE id = ?", (session["utente_id"],)).fetchone()
    if u and not email_verificata(conn, u["id"]):
        if _invia_verifica(conn, u["id"], u["nome"], u["email"]):
            flash("Ti abbiamo inviato un nuovo link: controlla la posta, anche tra la posta indesiderata.")
        else:
            flash("Hai già chiesto troppi link: riprova tra un'ora.")
    conn.close()
    return redirect(request.referrer or url_for("home"))


@app.after_request
def avviso_email(risposta):
    try:
        if ("utente_id" not in session or risposta.status_code != 200 or risposta.mimetype != "text/html"
                or request.endpoint in ("esci", "verifica_email_pagina", "reinvia_verifica", "static")):
            return risposta
        conn = get_db()
        ok = email_verificata(conn, session["utente_id"])
        conn.close()
        if ok:
            return risposta
        testo = risposta.get_data(as_text=True)
        if "avviso-email" in testo:
            return risposta
        import re as _re
        m = _re.search(r"<body[^>]*>", testo)
        if m:
            html = ("<div id='avviso-email'>📧 Conferma la tua email per creare banchetti e invitare altri utenti. "
                    "<form method='POST' action='" + url_for("reinvia_verifica") + "' style='display:inline'>"
                    "<button type='submit'>Invia di nuovo il link</button></form></div>")
            risposta.set_data(testo[:m.end()] + html + testo[m.end():])
    except Exception:
        pass
    return risposta


def _match_lista(conn, uid):
    righe = esegui(conn, """
        SELECT p.salvato_id AS x
        FROM preferiti_utenti p
        JOIN preferiti_utenti q ON q.utente_id = p.salvato_id AND q.salvato_id = p.utente_id
        WHERE p.utente_id = ?
    """, (uid,)).fetchall()
    bloccati = relazioni_bloccate(conn, uid)
    io = utente_per_id(conn, uid)
    miei = set_interessi((io["interessi"] if io else "") or "")
    risultato = []
    for r in righe:
        if r["x"] in bloccati:
            continue
        u = utente_per_id(conn, r["x"])
        if not u:
            continue
        risultato.append({"id": r["x"], "nome": u["nome"], "foto_url": u["foto_url"],
                          "citta": u["citta"] or "", "eta": eta_da(u["data_nascita"]),
                          "in_comune": len(miei & set_interessi(u["interessi"] or ""))})
    return risultato


def _match_schede(conn, uid, solo_citta):
    io = utente_per_id(conn, uid)
    miei = set_interessi((io["interessi"] if io else "") or "")
    sql = """
        SELECT u.id, u.nome, u.interessi, u.data_nascita, u.citta, u.foto_url
        FROM utenti u
        WHERE u.id != ? AND COALESCE(u.sospeso, 0) = 0 AND COALESCE(u.in_pausa, 0) = 0 AND COALESCE(u.match_visibile, 1) = 1
          AND u.id NOT IN (SELECT salvato_id FROM preferiti_utenti WHERE utente_id = ?)
          AND u.id NOT IN (SELECT scartato_id FROM match_scartati WHERE utente_id = ?)
    """
    par = [uid, uid, uid]
    citta = ((io["citta"] if io else "") or "").strip()
    if solo_citta and citta:
        sql += " AND LOWER(TRIM(COALESCE(u.citta, ''))) = LOWER(TRIM(?))"
        par.append(citta)
    sql += " LIMIT 400"
    righe = esegui(conn, sql, tuple(par)).fetchall()
    bloccati = relazioni_bloccate(conn, uid)
    risultato = []
    for r in righe:
        if r["id"] in bloccati:
            continue
        eta = eta_da(r["data_nascita"])
        if eta is None:
            continue
        risultato.append({"id": r["id"], "nome": r["nome"], "foto_url": r["foto_url"], "citta": r["citta"] or "",
                          "eta": eta, "in_comune": len(miei & set_interessi(r["interessi"] or ""))})
    risultato.sort(key=lambda x: (-x["in_comune"], x["nome"] or ""))
    return risultato[:24]


@app.route("/match")
@login_richiesto
def match_pagina():
    uid = session["utente_id"]
    conn = get_db()
    io = utente_per_id(conn, uid)
    citta = ((io["citta"] if io else "") or "").strip()
    tutte = request.args.get("tutte") == "1" or not citta
    elenco = _match_lista(conn, uid)
    schede = _match_schede(conn, uid, not tutte)
    r = esegui(conn, "SELECT match_visibile FROM utenti WHERE id = ?", (uid,)).fetchone()
    visibile = (r is None) or r["match_visibile"] is None or int(r["match_visibile"]) == 1
    conn.close()
    return render_template("match.html", elenco=elenco, schede=schede, visibile=visibile, citta=citta, tutte=tutte)


@app.route("/match/salva/<int:utente>", methods=["POST"])
@login_richiesto
def match_salva(utente):
    uid = session["utente_id"]
    conn = get_db()
    altro = utente_per_id(conn, utente)
    if utente == uid or not altro or utente in relazioni_bloccate(conn, uid):
        conn.close()
        abort(404)
    try:
        esegui(conn, "INSERT INTO preferiti_utenti (utente_id, salvato_id) VALUES (?, ?)", (uid, utente))
        conn.commit()
    except IntegrityError:
        conn.rollback()
    if e_match(conn, uid, utente):
        notifica(conn, utente, "match", session.get("utente_nome") or "Nuovo match",
                 "🤝 Hai un match! Ora potete scrivervi.", url_for("chat_privata", altro_id=uid), uid)
        notifica(conn, uid, "match", altro["nome"], "🤝 Hai un match! Ora potete scrivervi.",
                 url_for("chat_privata", altro_id=utente), utente)
        conn.commit()
        flash("🤝 È un match! Ora potete scrivervi.")
    else:
        flash("Salvato. Se anche l'altra persona ti salverà, sarà un match.")
    conn.close()
    return redirect(url_for("match_pagina", tutte=request.form.get("tutte", "") or None))


@app.route("/match/scorri/<int:utente>", methods=["POST"])
@login_richiesto
def match_scorri(utente):
    uid = session["utente_id"]
    if utente != uid:
        conn = get_db()
        try:
            esegui(conn, "INSERT INTO match_scartati (utente_id, scartato_id) VALUES (?, ?)", (uid, utente))
            conn.commit()
        except IntegrityError:
            conn.rollback()
        conn.close()
    return redirect(url_for("match_pagina", tutte=request.form.get("tutte", "") or None))


@app.route("/match/visibilita", methods=["POST"])
@login_richiesto
def match_visibilita():
    uid = session["utente_id"]
    valore = 1 if request.form.get("visibile") == "1" else 0
    conn = get_db()
    esegui(conn, "UPDATE utenti SET match_visibile = ? WHERE id = ?", (valore, uid))
    conn.commit()
    conn.close()
    flash("Ora compari nelle schede Match." if valore else "Non compari più nelle schede Match.")
    return redirect(url_for("match_pagina"))


def _in_silenzio(ora_h, da, a):
    da = 22 if da is None else int(da)
    a = 8 if a is None else int(a)
    if da == a:
        return False
    if da > a:
        return ora_h >= da or ora_h < a
    return da <= ora_h < a


def _gia_inviato(conn, uid, tavolo_id, tipo):
    r = esegui(conn, "SELECT 1 AS ok FROM promemoria_inviati WHERE utente_id = ? AND tavolo_id = ? AND tipo = ?",
               (uid, tavolo_id, tipo)).fetchone()
    return r is not None


def _segna_inviato(conn, uid, tavolo_id, tipo):
    try:
        esegui(conn, "INSERT INTO promemoria_inviati (utente_id, tavolo_id, tipo, creato_il) VALUES (?, ?, ?, ?)",
               (uid, tavolo_id, tipo, adesso_it().isoformat()))
    except IntegrityError:
        conn.rollback()


def esegui_promemoria():
    esiti = {"banchetti": 0, "cerchio": 0, "ci_manchi": 0, "zona": 0}
    ora = adesso_it()
    ora_n = ora.replace(tzinfo=None)
    h = ora_n.hour
    conn = get_db()

    righe = esegui(conn, """
        SELECT t.id AS tid, t.tema, t.data_ora, u.id AS uid, u.nome AS nome, u.silenzio_da, u.silenzio_a
        FROM iscrizioni i
        JOIN tavoli t ON t.id = i.tavolo_id
        JOIN utenti u ON u.id = i.utente_id
        WHERE t.data_ora > ? AND t.data_ora <= ?
          AND COALESCE(u.sospeso, 0) = 0 AND COALESCE(u.notif_promemoria, 1) = 1
    """, (ora_n.isoformat(timespec="minutes"),
          (ora_n + timedelta(hours=24)).isoformat(timespec="minutes"))).fetchall()
    for r in righe:
        if _in_silenzio(h, r["silenzio_da"], r["silenzio_a"]):
            continue
        try:
            dt = datetime.fromisoformat(r["data_ora"])
        except (TypeError, ValueError):
            continue
        tipo = "2h" if (dt - ora_n) <= timedelta(hours=2) else "24h"
        if _gia_inviato(conn, r["uid"], r["tid"], tipo):
            continue
        if tipo == "24h" and _gia_inviato(conn, r["uid"], r["tid"], "2h"):
            continue
        quando = "oggi" if dt.date() == ora_n.date() else "domani"
        primo_nome = (r["nome"] or "").strip().split(" ")[0]
        saluto = ("Ciao " + primo_nome + "! ") if primo_nome else ""
        if tipo == "2h":
            testo = (saluto + "Tra poco: «" + r["tema"] + "» " + quando + " alle " + dt.strftime("%H:%M")
                     + ". Scrivi nella chat del banchetto per dire che ci sei e coordinarti con gli altri.")
        else:
            testo = (saluto + "«" + r["tema"] + "» è " + quando + " alle " + dt.strftime("%H:%M")
                     + ". Usa la chat del banchetto per confermare la tua presenza e coordinarti con gli altri partecipanti.")
        notifica(conn, r["uid"], "promemoria", r["tema"], testo,
                 url_for("chat_tavolo", tavolo_id=r["tid"]))
        _segna_inviato(conn, r["uid"], r["tid"], tipo)
        if tipo == "2h":
            _segna_inviato(conn, r["uid"], r["tid"], "24h")
        esiti["banchetti"] += 1
    conn.commit()

    righe = esegui(conn, """
        SELECT p.tavolo_id AS tid, p.utente_id AS uid, p.scade_il, t.tema, u.silenzio_da, u.silenzio_a
        FROM cerchio_posti p
        JOIN tavoli t ON t.id = p.tavolo_id
        JOIN utenti u ON u.id = p.utente_id
        WHERE p.stato = 'attesa' AND p.scade_il > ? AND p.scade_il <= ?
          AND COALESCE(u.notif_promemoria, 1) = 1
          AND p.utente_id NOT IN (SELECT utente_id FROM iscrizioni WHERE tavolo_id = p.tavolo_id)
    """, (ora.isoformat(), (ora + timedelta(hours=6)).isoformat())).fetchall()
    for r in righe:
        if _in_silenzio(h, r["silenzio_da"], r["silenzio_a"]) or _gia_inviato(conn, r["uid"], r["tid"], "cerchio"):
            continue
        try:
            scade = datetime.fromisoformat(r["scade_il"]).strftime("%H:%M")
        except (TypeError, ValueError):
            scade = "a breve"
        notifica(conn, r["uid"], "promemoria", r["tema"],
                 "Il tuo posto riservato nel cerchio per «" + r["tema"] + "» scade alle " + scade + ": confermalo o liberalo.",
                 url_for("dettaglio_tavolo", tavolo_id=r["tid"]))
        _segna_inviato(conn, r["uid"], r["tid"], "cerchio")
        esiti["cerchio"] += 1
    conn.commit()

    righe = esegui(conn, """
        SELECT id, silenzio_da, silenzio_a FROM utenti
        WHERE COALESCE(sospeso, 0) = 0 AND COALESCE(in_pausa, 0) = 0 AND COALESCE(notif_ci_manchi, 1) = 1
          AND ultimo_accesso IS NOT NULL AND ultimo_accesso < ?
          AND (ultimo_ci_manchi IS NULL OR ultimo_ci_manchi < ?)
    """, ((ora - timedelta(days=10)).isoformat(), (ora - timedelta(days=30)).isoformat())).fetchall()
    for r in righe:
        if _in_silenzio(h, r["silenzio_da"], r["silenzio_a"]):
            continue
        notifica(conn, r["id"], "ci_manchi", "Symposium",
                 "Sono 10 giorni che non passi: guarda i nuovi banchetti vicino a te.", url_for("home"))
        esegui(conn, "UPDATE utenti SET ultimo_ci_manchi = ? WHERE id = ?", (ora.isoformat(), r["id"]))
        esiti["ci_manchi"] += 1
    conn.commit()

    if h >= 9:
        oggi = ora_n.strftime("%Y-%m-%d")
        righe = esegui(conn, """
            SELECT id, citta, silenzio_da, silenzio_a FROM utenti
            WHERE COALESCE(sospeso, 0) = 0 AND COALESCE(in_pausa, 0) = 0 AND COALESCE(notif_zona, 0) = 1
              AND citta IS NOT NULL AND LENGTH(TRIM(citta)) > 0 AND COALESCE(ultimo_riepilogo, '') != ?
        """, (oggi,)).fetchall()
        for r in righe:
            if _in_silenzio(h, r["silenzio_da"], r["silenzio_a"]):
                continue
            n = int(esegui(conn, """
                SELECT COUNT(*) AS n FROM tavoli
                WHERE LOWER(TRIM(COALESCE(citta, ''))) = LOWER(TRIM(?)) AND creato_il > ? AND data_ora > ?
                  AND COALESCE(esclusivo, 0) = 0 AND COALESCE(organizzatore_id, 0) != ?
            """, (r["citta"], (datetime.now() - timedelta(hours=24)).isoformat(),
                  ora_n.isoformat(timespec="minutes"), r["id"])).fetchone()["n"])
            if n > 0:
                notifica(conn, r["id"], "riepilogo", "Symposium",
                         ("C'è %d nuovo banchetto" if n == 1 else "Ci sono %d nuovi banchetti") % n + " a " + r["citta"] + ".",
                         url_for("home", citta=r["citta"]))
                esiti["zona"] += 1
            esegui(conn, "UPDATE utenti SET ultimo_riepilogo = ? WHERE id = ?", (oggi, r["id"]))
        conn.commit()

    scadute = esegui(conn, """
        SELECT r.id, r.utente_id, t.id AS tid, t.tema
        FROM richieste r JOIN tavoli t ON t.id = r.tavolo_id
        WHERE r.stato = 'attesa' AND r.creato_il < ?
    """, ((datetime.now() - timedelta(hours=72)).isoformat(),)).fetchall()
    for r in scadute:
        esegui(conn, "DELETE FROM richieste WHERE id = ?", (r["id"],))
        notifica(conn, r["utente_id"], "richiesta", r["tema"],
                 "La tua richiesta per «" + r["tema"] + "» è scaduta senza risposta: puoi riprovare o cercare un altro banchetto.",
                 url_for("dettaglio_tavolo", tavolo_id=r["tid"]))
        esiti["scadute"] = esiti.get("scadute", 0) + 1
    conn.commit()

    vecchie = esegui(conn, """
        SELECT t.id AS tid, t.tema, t.organizzatore_id, COUNT(*) AS n
        FROM richieste r JOIN tavoli t ON t.id = r.tavolo_id
        WHERE r.stato = 'attesa' AND r.creato_il < ?
        GROUP BY t.id, t.tema, t.organizzatore_id
    """, ((datetime.now() - timedelta(hours=24)).isoformat(),)).fetchall()
    for r in vecchie:
        if not r["organizzatore_id"] or _gia_inviato(conn, r["organizzatore_id"], r["tid"], "richieste"):
            continue
        notifica(conn, r["organizzatore_id"], "richiesta", r["tema"],
                 "Hai richieste in attesa per «" + r["tema"] + "»: rispondi prima che scadano.",
                 url_for("dettaglio_tavolo", tavolo_id=r["tid"]))
        _segna_inviato(conn, r["organizzatore_id"], r["tid"], "richieste")
    conn.commit()

    for r in esegui(conn, "SELECT id, utente_id, importo, motivo FROM rimborsi_pendenti ORDER BY id LIMIT 20").fetchall():
        if _rimborsa_alx(conn, r["utente_id"], r["importo"], r["motivo"], salva_pendente=False):
            esegui(conn, "DELETE FROM rimborsi_pendenti WHERE id = ?", (r["id"],))
            esiti["rimborsi"] = esiti.get("rimborsi", 0) + 1
    if 9 <= h < 21:
        limite = (adesso_it() + timedelta(days=AVVISO_SCADENZA_GIORNI)).isoformat()
        for r in esegui(conn, "SELECT utente_id, SUM(residuo) AS tot FROM stateri_lotti WHERE residuo > 0 AND avvisato = 0 AND scade_il < ? GROUP BY utente_id",
                        (limite,)).fetchall():
            notifica(conn, r["utente_id"], "wallet", "Portafoglio Stateri",
                     "%d stateri scadono entro %d giorni: usali per i banchetti!" % (int(r["tot"]), AVVISO_SCADENZA_GIORNI),
                     url_for("wallet"))
            esegui(conn, "UPDATE stateri_lotti SET avvisato = 1 WHERE utente_id = ? AND avvisato = 0 AND scade_il < ?",
                   (r["utente_id"], limite))
        conn.commit()
    esiti["ricorrenti"] = crea_ricorrenze(conn)
    conn.commit()

    conn.close()
    return esiti


@app.route("/interno/promemoria", methods=["POST"])
def interno_promemoria():
    import hmac as _hmac_i
    chiave = os.environ.get("ALEXANDRIA_API_KEY", "").strip()
    if not chiave:
        abort(503)
    ricevuta = request.headers.get("X-Symposium-Key", "")
    if not ricevuta or not _hmac_i.compare_digest(ricevuta, chiave):
        abort(403)
    return jsonify(esegui_promemoria())


@app.route("/admin/promemoria-prova", methods=["POST"])
@solo_admin
def admin_promemoria_prova():
    e = esegui_promemoria()
    flash("Promemoria inviati: %d banchetti, %d cerchio, %d «ci manchi», %d riepiloghi." %
          (e["banchetti"], e["cerchio"], e["ci_manchi"], e["zona"]))
    return redirect(url_for("admin"))


@app.before_request
def traccia_accesso():
    try:
        uid = session.get("utente_id")
        if not uid or request.endpoint in (None, "static"):
            return None
        import time as _t
        adesso = _t.time()
        if adesso - float(session.get("acc", 0)) < 3600:
            return None
        session["acc"] = adesso
        conn = get_db()
        esegui(conn, "UPDATE utenti SET ultimo_accesso = ? WHERE id = ?", (adesso_it().isoformat(), uid))
        conn.commit()
        conn.close()
    except Exception:
        pass
    return None


@app.route("/promemoria", methods=["GET", "POST"])
@login_richiesto
def promemoria_pref():
    uid = session["utente_id"]
    conn = get_db()
    if request.method == "POST":
        def ora_valida(campo, predefinito):
            try:
                v = int(request.form.get(campo, ""))
            except ValueError:
                return predefinito
            return v if 0 <= v <= 23 else predefinito

        esegui(conn, """
            UPDATE utenti SET notif_promemoria = ?, notif_ci_manchi = ?, notif_zona = ?,
                              silenzio_da = ?, silenzio_a = ? WHERE id = ?
        """, (1 if request.form.get("promemoria") == "1" else 0,
              1 if request.form.get("ci_manchi") == "1" else 0,
              1 if request.form.get("zona") == "1" else 0,
              ora_valida("silenzio_da", 22), ora_valida("silenzio_a", 8), uid))
        conn.commit()
        conn.close()
        flash("Preferenze salvate.")
        return redirect(url_for("promemoria_pref"))
    p = esegui(conn, """
        SELECT COALESCE(notif_promemoria, 1) AS promemoria, COALESCE(notif_ci_manchi, 1) AS ci_manchi,
               COALESCE(notif_zona, 0) AS zona, COALESCE(silenzio_da, 22) AS silenzio_da,
               COALESCE(silenzio_a, 8) AS silenzio_a
        FROM utenti WHERE id = ?
    """, (uid,)).fetchone()
    conn.close()
    return render_template("promemoria.html", p=p)


def miei_banchetti_home():
    uid = session.get("utente_id")
    if not uid:
        return []
    try:
        conn = get_db()
        righe = esegui(conn, """
            SELECT t.id, t.tema, t.data_ora, t.posti_totali, t.citta, t.organizzatore_id, t.foto_url,
                   l.nome AS locale_nome,
                   (SELECT COUNT(*) FROM iscrizioni x WHERE x.tavolo_id = t.id) AS iscritti
            FROM tavoli t
            JOIN iscrizioni i ON i.tavolo_id = t.id AND i.utente_id = ?
            LEFT JOIN locali l ON t.locale_id = l.id
            WHERE t.data_ora >= ?
            ORDER BY t.data_ora ASC
            LIMIT 6
        """, (uid, adesso_it().replace(tzinfo=None).isoformat(timespec="minutes"))).fetchall()
        conn.close()
        return righe
    except Exception:
        return []


app.jinja_env.globals["miei_banchetti_home"] = miei_banchetti_home


BANNER_COOKIE = """<style>
#cookie-banner{position:fixed;left:8px;right:8px;bottom:8px;z-index:9999;background:#ecdfb7;color:#0f2468;border:2px solid #c8971f;border-radius:12px;padding:12px;box-shadow:0 4px 14px rgba(0,0,0,.45);font:15px/1.4 Georgia,serif;display:none}
#cookie-banner p{margin:0 0 8px}
#cookie-banner .cb-azioni{display:flex;gap:6px;flex-wrap:wrap}
#cookie-banner button{flex:1 1 30%;padding:9px 6px;border-radius:8px;border:2px solid #c8971f;background:#0d2a78;color:#ffe27a;font:inherit;font-weight:700;cursor:pointer}
#cookie-banner label{display:block;margin:6px 0}
#cb-pers{display:none;margin:8px 0}
#cookie-gestisci{position:fixed;left:10px;bottom:10px;z-index:9998;width:40px;height:40px;border-radius:50%;border:2px solid #c8971f;background:#0d2a78;font-size:20px;cursor:pointer;display:none}
</style>
<div id="cookie-banner">
<p>🦉 Usiamo cookie tecnici necessari al funzionamento. Con il tuo consenso carichiamo anche servizi di terzi (caratteri di Google e mappe), che ricevono il tuo indirizzo IP. Nessun cookie pubblicitario.</p>
<div id="cb-pers">
<label><input type="checkbox" checked disabled> Necessari (sempre attivi)</label>
<label><input type="checkbox" id="cb-terzi"> Servizi esterni: caratteri Google e mappe</label>
<button id="cb-salva" type="button">Salva la scelta</button>
</div>
<div class="cb-azioni">
<button id="cb-tutti" type="button">Accetta tutti</button>
<button id="cb-rifiuta" type="button">Rifiuta non necessari</button>
<button id="cb-pers-btn" type="button">Personalizza</button>
</div>
</div>
<button id="cookie-gestisci" type="button" title="Preferenze cookie" aria-label="Preferenze cookie">🦉</button>
<script>
(function () {
  function leggi() { var m = document.cookie.match(/(?:^|; )symp_cookie=([^;]*)/); return m ? m[1] : null; }
  function scrivi(v) { document.cookie = "symp_cookie=" + v + "; max-age=15552000; path=/; SameSite=Lax"; }
  var b = document.getElementById("cookie-banner");
  var g = document.getElementById("cookie-gestisci");
  var pers = document.getElementById("cb-pers");
  var casella = document.getElementById("cb-terzi");
  function mostra() { casella.checked = (leggi() === "terzi"); b.style.display = "block"; g.style.display = "none"; }
  function chiudi() { b.style.display = "none"; g.style.display = "block"; }
  function scegli(v) {
    var prima = leggi();
    scrivi(v);
    chiudi();
    if ((prima === "terzi") !== (v === "terzi")) { location.reload(); }
  }
  document.getElementById("cb-tutti").onclick = function () { scegli("terzi"); };
  document.getElementById("cb-rifiuta").onclick = function () { scegli("no"); };
  document.getElementById("cb-pers-btn").onclick = function () { pers.style.display = (pers.style.display === "block") ? "none" : "block"; };
  document.getElementById("cb-salva").onclick = function () { scegli(casella.checked ? "terzi" : "no"); };
  g.onclick = mostra;
  window.apriCookie = mostra;
  if (leggi() === null) { mostra(); } else { chiudi(); }
})();
</script>
"""

PAGINA_MAPPA_CONSENSO = """<!DOCTYPE html>
<html lang="it"><head><meta charset="UTF-8"><meta name="viewport" content="width=device-width, initial-scale=1.0"><title>Mappa - Symposium</title><link rel="stylesheet" href="/static/css/style.css"><meta name="theme-color" content="#1a46ac"></head>
<body><header><h1>Symposium</h1></header>
<main><h3 class="titolo-sezione">🗺️ Mappa</h3>
<p class="nota">La mappa usa servizi esterni (OpenStreetMap e unpkg.com): per mostrarla il tuo indirizzo IP viene comunicato a questi servizi. Serve il tuo consenso.</p>
<button id="mappa-consenti" class="btn-nuovo" type="button">Consenti e mostra la mappa</button>
<p><a class="link-dettaglio" href="/">Vai all'elenco dei banchetti</a></p></main>
<script>document.getElementById("mappa-consenti").onclick = function () { document.cookie = "symp_cookie=terzi; max-age=15552000; path=/; SameSite=Lax"; location.reload(); };</script>
</body></html>"""


@app.after_request
def gestione_cookie(risposta):
    try:
        if risposta.status_code != 200 or risposta.mimetype != "text/html" or request.endpoint in (None, "static"):
            return risposta
        import re as _re
        testo = risposta.get_data(as_text=True)
        if "</body>" not in testo or "cookie-banner" in testo:
            return risposta
        if request.cookies.get("symp_cookie") != "terzi":
            if request.endpoint == "mappa":
                risposta.set_data(PAGINA_MAPPA_CONSENSO.replace("</body>", BANNER_COOKIE + "</body>", 1))
                return risposta
            testo = _re.sub(r"<link[^>]*fonts\.(?:googleapis|gstatic)\.com[^>]*>", "", testo, flags=_re.I)
            testo = _re.sub(r"<script[^>]*unpkg\.com[^>]*></script>", "", testo, flags=_re.I)
            testo = _re.sub(r"<link[^>]*unpkg\.com[^>]*>", "", testo, flags=_re.I)
        risposta.set_data(testo.replace("</body>", BANNER_COOKIE + "</body>", 1))
    except Exception:
        pass
    return risposta


def _spesa_di(tavolo_id):
    try:
        conn = get_db()
        r = esegui(conn, "SELECT spesa_indicativa FROM tavoli WHERE id = ?", (tavolo_id,)).fetchone()
        conn.close()
        return int(r["spesa_indicativa"]) if r and r["spesa_indicativa"] else None
    except Exception:
        return None


app.jinja_env.globals["spesa_di"] = _spesa_di


DOMANDE_SOCRATE = [
    "Qual è il piatto che ti riporta subito all'infanzia?",
    "Se potessi cenare con un personaggio della mitologia greca, chi sceglieresti e perché?",
    "Qual è il viaggio che ti ha cambiato di più?",
    "Quale libro regaleresti a tutti i presenti?",
    "Qual è la cosa più bizzarra che hai mai mangiato?",
    "Se aprissi un locale, che cosa serviresti?",
    "Qual è un talento nascosto che nessuno immagina?",
    "Qual è la canzone che ti mette sempre di buon umore?",
    "Cosa faresti con una giornata libera in più alla settimana?",
    "Qual è il miglior consiglio che hai ricevuto?",
    "Qual è il posto del cuore dove torneresti sempre?",
    "Quale epoca storica ti piacerebbe visitare per un giorno?",
    "Qual è la tua passione che occupa più tempo?",
    "Cosa ti fa ridere fino alle lacrime?",
    "Se la tua vita fosse un film, di che genere sarebbe?",
    "Qual è il piatto che cucini per fare bella figura?",
    "Che cosa ti piacerebbe imparare quest'anno?",
    "Qual è il ricordo più bello legato a una tavola imbandita?",
    "Mare, montagna o città? Racconta perché.",
    "Che mestiere volevi fare da bambino?",
    "Qual è l'oggetto a cui sei più affezionato?",
    "Di quale invenzione non potresti proprio fare a meno?",
    "Qual è un'abitudine strana che hai?",
    "Cosa non manca mai nel tuo frigorifero?",
    "Se potessi parlare al volo una lingua in più, quale sceglieresti?",
    "Qual è stata la serata più memorabile degli ultimi anni?",
    "Qual è l'ultima cosa che ti ha davvero sorpreso?",
    "Quale dono vorresti ricevere dagli dei?",
    "Qual è il tuo rituale preferito del fine settimana?",
    "Quale film hai visto più di tre volte?",
]

app.jinja_env.globals["domande_socrate"] = lambda: DOMANDE_SOCRATE


@app.route("/tavolo/<int:tavolo_id>/calendario.ics")
def calendario_tavolo(tavolo_id):
    from flask import Response as _Resp
    conn = get_db()
    t = esegui(conn, """
        SELECT t.tema, t.data_ora, t.citta, l.nome AS locale_nome
        FROM tavoli t LEFT JOIN locali l ON t.locale_id = l.id WHERE t.id = ?
    """, (tavolo_id,)).fetchone()
    conn.close()
    if not t:
        abort(404)
    try:
        inizio = datetime.fromisoformat(str(t["data_ora"])).replace(tzinfo=None)
    except (TypeError, ValueError):
        abort(404)
    fine = inizio + timedelta(hours=2)

    def esc(x):
        return str(x or "").replace("\\", "\\\\").replace(";", "\\;").replace(",", "\\,").replace("\n", "\\n")

    luogo = ", ".join([p for p in (t["locale_nome"], t["citta"]) if p])
    link = request.url_root.rstrip("/") + url_for("dettaglio_tavolo", tavolo_id=tavolo_id)
    righe = [
        "BEGIN:VCALENDAR",
        "VERSION:2.0",
        "PRODID:-//Symposium//IT",
        "BEGIN:VEVENT",
        "UID:banchetto-%d@symposium" % tavolo_id,
        "DTSTAMP:" + datetime.utcnow().strftime("%Y%m%dT%H%M%SZ"),
        "DTSTART:" + inizio.strftime("%Y%m%dT%H%M%S"),
        "DTEND:" + fine.strftime("%Y%m%dT%H%M%S"),
        "SUMMARY:" + esc("Banchetto: " + (t["tema"] or "Symposium")),
        "LOCATION:" + esc(luogo),
        "DESCRIPTION:" + esc("Banchetto su Symposium. Dettagli: " + link),
        "END:VEVENT",
        "END:VCALENDAR",
    ]
    return _Resp("\r\n".join(righe) + "\r\n", mimetype="text/calendar",
                 headers={"Content-Disposition": 'attachment; filename="banchetto.ics"'})


import os
from flask import jsonify


def _chiavi_push(conn):
    r = esegui(conn, "SELECT privata, pubblica FROM push_chiavi ORDER BY id LIMIT 1").fetchone()
    if r:
        return r["privata"], r["pubblica"]
    import base64
    from cryptography.hazmat.primitives import serialization
    from cryptography.hazmat.primitives.asymmetric import ec
    chiave = ec.generate_private_key(ec.SECP256R1())
    privata_raw = chiave.private_numbers().private_value.to_bytes(32, "big")
    pubblica_raw = chiave.public_key().public_bytes(serialization.Encoding.X962,
                                                    serialization.PublicFormat.UncompressedPoint)

    def b64(x):
        return base64.urlsafe_b64encode(x).rstrip(b"=").decode()

    try:
        esegui(conn, "INSERT INTO push_chiavi (privata, pubblica) VALUES (?, ?)", (b64(privata_raw), b64(pubblica_raw)))
        conn.commit()
    except IntegrityError:
        conn.rollback()
    r = esegui(conn, "SELECT privata, pubblica FROM push_chiavi ORDER BY id LIMIT 1").fetchone()
    return r["privata"], r["pubblica"]


def _spedisci_push(elenco, dati, privata, claim):
    try:
        from pywebpush import WebPushException, webpush
    except Exception:
        return
    morti = []
    for endpoint, p256dh, auth in elenco:
        try:
            webpush(subscription_info={"endpoint": endpoint, "keys": {"p256dh": p256dh, "auth": auth}},
                    data=dati, vapid_private_key=privata, vapid_claims=dict(claim), ttl=3600)
        except WebPushException as e:
            codice = getattr(getattr(e, "response", None), "status_code", None)
            if codice in (404, 410):
                morti.append(endpoint)
        except Exception:
            pass
    if morti:
        try:
            with app.app_context():
                c = get_db()
                for e in morti:
                    esegui(c, "DELETE FROM push_iscrizioni WHERE endpoint = ?", (e,))
                c.commit()
                c.close()
        except Exception:
            pass


def _invia_push(conn, utente_id, titolo, testo, link):
    try:
        import json
        import threading
        u = esegui(conn, "SELECT silenzio_da, silenzio_a FROM utenti WHERE id = ?", (utente_id,)).fetchone()
        if u and _in_silenzio(adesso_it().hour, u["silenzio_da"], u["silenzio_a"]):
            return
        righe = esegui(conn, "SELECT endpoint, p256dh, auth FROM push_iscrizioni WHERE utente_id = ?", (utente_id,)).fetchall()
        if not righe:
            return
        privata, _pubblica = _chiavi_push(conn)
        elenco = [(x["endpoint"], x["p256dh"], x["auth"]) for x in righe]
        dati = json.dumps({"titolo": titolo or "Symposium", "testo": testo or "", "link": link or "/"})
        claim = {"sub": "mailto:" + (os.environ.get("ADMIN_EMAIL", "").strip() or "admin@symposium.app")}
        threading.Thread(target=_spedisci_push, args=(elenco, dati, privata, claim), daemon=True).start()
    except Exception:
        pass


@app.route("/push/chiave")
def push_chiave():
    conn = get_db()
    _privata, pubblica = _chiavi_push(conn)
    conn.close()
    return jsonify({"chiave": pubblica})


@app.route("/push/iscrivi", methods=["POST"])
@login_richiesto
def push_iscrivi():
    d = request.get_json(silent=True) or {}
    endpoint = d.get("endpoint", "")
    k = d.get("keys") or {}
    if not endpoint or not k.get("p256dh") or not k.get("auth"):
        return jsonify({"ok": False}), 400
    conn = get_db()
    esegui(conn, "DELETE FROM push_iscrizioni WHERE endpoint = ?", (endpoint,))
    esegui(conn, "INSERT INTO push_iscrizioni (utente_id, endpoint, p256dh, auth, creato_il) VALUES (?, ?, ?, ?, ?)",
           (session["utente_id"], endpoint, k["p256dh"], k["auth"], adesso_it().isoformat()))
    conn.commit()
    conn.close()
    return jsonify({"ok": True})


@app.route("/push/prova", methods=["POST"])
@login_richiesto
def push_prova():
    conn = get_db()
    notifica(conn, session["utente_id"], "prova", "Symposium", "Notifica di prova: funziona!", url_for("home"))
    conn.commit()
    conn.close()
    return jsonify({"ok": True})


@app.route("/benvenuto")
def benvenuto():
    conn = get_db()
    adesso = adesso_it().replace(tzinfo=None).isoformat(timespec="minutes")
    try:
        utenti = int(esegui(conn, "SELECT COUNT(*) AS n FROM utenti WHERE COALESCE(sospeso, 0) = 0").fetchone()["n"])
        programma = int(esegui(conn, "SELECT COUNT(*) AS n FROM tavoli WHERE data_ora >= ?", (adesso,)).fetchone()["n"])
        citta = int(esegui(conn, """
            SELECT COUNT(DISTINCT LOWER(TRIM(citta))) AS n FROM tavoli
            WHERE data_ora >= ? AND citta IS NOT NULL AND LENGTH(TRIM(citta)) > 0
        """, (adesso,)).fetchone()["n"])
    except Exception:
        utenti = programma = citta = 0
    conn.close()
    mostra = utenti >= 20 or programma >= 5
    return render_template("benvenuto.html", utenti=utenti, programma=programma, citta=citta, mostra=mostra)


@app.route("/wallet/apri", methods=["POST"])
@login_richiesto
def wallet_apri():
    uid = session["utente_id"]
    conn = get_db()
    if not esegui(conn, "SELECT 1 AS ok FROM wallet_alx WHERE utente_id = ?", (uid,)).fetchone():
        try:
            esegui(conn, "INSERT INTO wallet_alx (utente_id, saldo, creato_il) VALUES (?, 0, ?)", (uid, adesso_it().isoformat()))
            conn.commit()
        except IntegrityError:
            conn.rollback()
    conn.close()
    flash("Il tuo Portafoglio Stateri è aperto.")
    return redirect(url_for("wallet"))


@app.route("/admin/alx", methods=["POST"])
@solo_admin
def admin_alx():
    email = request.form.get("email", "").strip().lower()
    try:
        importo = int(request.form.get("importo", ""))
    except ValueError:
        importo = 0
    conn = get_db()
    u = esegui(conn, "SELECT id, nome FROM utenti WHERE LOWER(email) = ?", (email,)).fetchone()
    if not u or importo < 1 or importo > 100000:
        conn.close()
        flash("Utente non trovato o importo non valido (da 1 a 100000).")
        return redirect(url_for("admin"))
    if esegui(conn, "SELECT 1 AS ok FROM wallet_alx WHERE utente_id = ?", (u["id"],)).fetchone():
        esegui(conn, "UPDATE wallet_alx SET saldo = saldo + ? WHERE utente_id = ?", (importo, u["id"]))
    else:
        esegui(conn, "INSERT INTO wallet_alx (utente_id, saldo, creato_il) VALUES (?, ?, ?)",
               (u["id"], importo, adesso_it().isoformat()))
    esegui(conn, "INSERT INTO wallet_alx_mov (utente_id, tipo, importo, creato_il) VALUES (?, 'ricarica', ?, ?)",
           (u["id"], importo, adesso_it().isoformat()))
    notifica(conn, u["id"], "wallet", "Portafoglio Stateri", "Hai ricevuto %d stateri nel tuo Portafoglio Stateri." % importo, url_for("wallet"))
    conn.commit()
    conn.close()
    flash("Accreditati %d stateri a %s." % (importo, u["nome"]))
    return redirect(url_for("admin"))


AGG_URL_PREDEFINITO = "https://play.google.com/store/apps/details?id=app.symposiumapp.twa"
_agg_cache = {"v": "", "ts": 0}


def versione_aggiornamento():
    import time
    if time.time() - _agg_cache["ts"] < 60:
        return _agg_cache["v"]
    try:
        conn = get_db()
        v = leggi_impostazione(conn, "aggiornamento_app").strip()
        conn.close()
    except Exception:
        v = ""
    _agg_cache["v"] = v
    _agg_cache["ts"] = time.time()
    return v


@app.context_processor
def _agg_ctx():
    return {"agg_versione": versione_aggiornamento}


@app.after_request
def banner_aggiornamento(risposta):
    try:
        if (
            risposta.status_code != 200
            or risposta.mimetype != "text/html"
            or request.endpoint in (None, "static", "service_worker")
        ):
            return risposta
        v = versione_aggiornamento()
        if not v:
            return risposta
        testo = risposta.get_data(as_text=True)
        if "<main>" not in testo:
            return risposta
        store = os.environ.get("PLAYSTORE_URL", "").strip() or AGG_URL_PREDEFINITO
        html = render_template("_aggiornamento.html", versione=v, store=store)
        risposta.set_data(testo.replace("<main>", "<main>" + html, 1))
    except Exception:
        pass
    return risposta


@app.after_request
def banner_notifiche(risposta):
    try:
        if (
            risposta.status_code != 200
            or risposta.mimetype != "text/html"
            or request.endpoint != "home"
            or not session.get("utente_id")
        ):
            return risposta
        testo = risposta.get_data(as_text=True)
        if "<main>" not in testo:
            return risposta
        html = render_template("_notifiche_banner.html")
        _c = get_db()
        _r = esegui(_c, "SELECT COALESCE(unisci_nascosto, 0) AS n FROM utenti WHERE id = ?", (session["utente_id"],)).fetchone()
        _c.close()
        if not (_r and _r["n"]):
            html += render_template("_unisci_banner.html")
        risposta.set_data(testo.replace("<main>", "<main>" + html, 1))
    except Exception:
        pass
    return risposta


@app.route("/admin/aggiornamento", methods=["POST"])
@solo_admin
def admin_aggiornamento():
    conn = get_db()
    if request.form.get("azione") == "attiva":
        v = request.form.get("versione", "").strip()[:20]
        if not v:
            conn.close()
            flash("Scrivi il numero della nuova versione (ad esempio 1.0.1).")
            return redirect(url_for("admin"))
        scrivi_impostazione(conn, "aggiornamento_app", v)
        flash("Banner di aggiornamento attivato per la versione %s." % v)
    else:
        scrivi_impostazione(conn, "aggiornamento_app", "")
        flash("Banner di aggiornamento disattivato.")
    conn.commit()
    conn.close()
    _agg_cache["ts"] = 0
    return redirect(url_for("admin"))


def _ospiti_info(tavolo_id):
    uid = session.get("utente_id")
    vuoto = {"lista": [], "mio": None, "puo": False}
    try:
        conn = get_db()
        righe = esegui(conn, """
            SELECT o.nome, o.utente_id, u.nome AS host
            FROM ospiti_tavolo o JOIN utenti u ON u.id = o.utente_id
            WHERE o.tavolo_id = ? AND o.utente_id IN (SELECT utente_id FROM iscrizioni WHERE tavolo_id = o.tavolo_id)
            ORDER BY o.id
        """, (tavolo_id,)).fetchall()
        t = esegui(conn, """
            SELECT su_richiesta, posti_totali,
                   (SELECT COUNT(*) FROM iscrizioni WHERE tavolo_id = ?) AS iscritti
            FROM tavoli WHERE id = ?
        """, (tavolo_id, tavolo_id)).fetchone()
        res = {"lista": [{"nome": r["nome"], "host": r["host"]} for r in righe], "mio": None, "puo": False}
        if uid and t:
            mio = next((r for r in righe if r["utente_id"] == uid), None)
            if mio:
                res["mio"] = mio["nome"]
            elif (e_iscritto(conn, tavolo_id, uid) and not t["su_richiesta"]
                  and int(t["iscritti"]) + _riservati(conn, tavolo_id) + 1 <= int(t["posti_totali"])):
                res["puo"] = True
        conn.close()
        return res
    except Exception:
        return vuoto


app.jinja_env.globals["ospiti_info"] = _ospiti_info


@app.route("/tavolo/<int:tavolo_id>/ospite", methods=["POST"])
@login_richiesto
def ospite_aggiungi(tavolo_id):
    uid = session["utente_id"]
    nome = request.form.get("nome", "").strip()[:40]
    if not nome:
        flash("Scrivi il nome del tuo ospite.")
        return redirect(url_for("dettaglio_tavolo", tavolo_id=tavolo_id))
    conn = get_db()
    t = esegui(conn, """
        SELECT su_richiesta, posti_totali, organizzatore_id, tema,
               (SELECT COUNT(*) FROM iscrizioni WHERE tavolo_id = ?) AS iscritti
        FROM tavoli WHERE id = ?
    """, (tavolo_id, tavolo_id)).fetchone()
    if not t or not e_iscritto(conn, tavolo_id, uid):
        flash("Per portare un ospite devi prima prendere posto.")
    elif t["su_richiesta"]:
        flash("Questo banchetto è su richiesta: l'organizzatore approva ogni persona, quindi non si possono portare ospiti.")
    elif int(t["iscritti"]) + _riservati(conn, tavolo_id) + 1 > int(t["posti_totali"]):
        flash("Non ci sono posti liberi per un ospite.")
    else:
        try:
            esegui(conn, "INSERT INTO ospiti_tavolo (tavolo_id, utente_id, nome, creato_il) VALUES (?, ?, ?, ?)",
                   (tavolo_id, uid, nome, adesso_it().isoformat()))
            if t["organizzatore_id"] and t["organizzatore_id"] != uid:
                notifica(conn, t["organizzatore_id"], "iscrizione", t["tema"],
                         (session.get("utente_nome") or "Un partecipante") + " porta un ospite: " + nome,
                         url_for("dettaglio_tavolo", tavolo_id=tavolo_id), uid)
            conn.commit()
            flash("Ospite aggiunto: occupa un posto al tavolo.")
        except IntegrityError:
            conn.rollback()
            flash("Hai già un ospite per questo banchetto.")
    conn.close()
    return redirect(url_for("dettaglio_tavolo", tavolo_id=tavolo_id))


@app.route("/tavolo/<int:tavolo_id>/ospite/rimuovi", methods=["POST"])
@login_richiesto
def ospite_rimuovi(tavolo_id):
    conn = get_db()
    esegui(conn, "DELETE FROM ospiti_tavolo WHERE tavolo_id = ? AND utente_id = ?", (tavolo_id, session["utente_id"]))
    conn.commit()
    conn.close()
    flash("Ospite rimosso: il posto è di nuovo libero.")
    return redirect(url_for("dettaglio_tavolo", tavolo_id=tavolo_id))


def _dopo_di(tavolo_id):
    try:
        conn = get_db()
        r = esegui(conn, "SELECT dopo_cena FROM tavoli WHERE id = ?", (tavolo_id,)).fetchone()
        conn.close()
        return ((r["dopo_cena"] or "").strip() or None) if r else None
    except Exception:
        return None


app.jinja_env.globals["dopo_di"] = _dopo_di


def _ricordi_info(tavolo_id):
    uid = session.get("utente_id")
    vuoto = {"foto": [], "puo": False}
    try:
        if not uid:
            return vuoto
        conn = get_db()
        if not e_iscritto(conn, tavolo_id, uid):
            conn.close()
            return vuoto
        t = esegui(conn, "SELECT data_ora FROM tavoli WHERE id = ?", (tavolo_id,)).fetchone()
        passato = bool(t and str(t["data_ora"]) <= adesso_it().replace(tzinfo=None).isoformat(timespec="minutes"))
        righe = esegui(conn, "SELECT id, utente_id, foto_url FROM ricordi_tavolo WHERE tavolo_id = ? ORDER BY id",
                       (tavolo_id,)).fetchall()
        miei = sum(1 for r in righe if r["utente_id"] == uid)
        res = {"foto": [{"id": r["id"], "foto_url": r["foto_url"], "mio": r["utente_id"] == uid} for r in righe],
               "puo": passato and miei < 5}
        conn.close()
        return res
    except Exception:
        return vuoto


app.jinja_env.globals["ricordi_info"] = _ricordi_info


@app.route("/tavolo/<int:tavolo_id>/ricordo", methods=["POST"])
@login_richiesto
def ricordo_aggiungi(tavolo_id):
    info_r = _ricordi_info(tavolo_id)
    if not info_r["puo"]:
        flash("Puoi aggiungere ricordi solo dopo la serata e fino a 5 foto.")
        return redirect(url_for("dettaglio_tavolo", tavolo_id=tavolo_id))
    foto = salva_foto(request.files.get("foto"), "tavoli")
    if not foto:
        flash("Foto non valida: scegli un'immagine.")
        return redirect(url_for("dettaglio_tavolo", tavolo_id=tavolo_id))
    conn = get_db()
    esegui(conn, "INSERT INTO ricordi_tavolo (tavolo_id, utente_id, foto_url, creato_il) VALUES (?, ?, ?, ?)",
           (tavolo_id, session["utente_id"], foto, adesso_it().isoformat()))
    conn.commit()
    conn.close()
    flash("Ricordo aggiunto.")
    return redirect(url_for("dettaglio_tavolo", tavolo_id=tavolo_id))


@app.route("/tavolo/<int:tavolo_id>/ricordo/<int:ricordo_id>/elimina", methods=["POST"])
@login_richiesto
def ricordo_elimina(tavolo_id, ricordo_id):
    conn = get_db()
    esegui(conn, "DELETE FROM ricordi_tavolo WHERE id = ? AND tavolo_id = ? AND utente_id = ?",
           (ricordo_id, tavolo_id, session["utente_id"]))
    conn.commit()
    conn.close()
    flash("Ricordo eliminato.")
    return redirect(url_for("dettaglio_tavolo", tavolo_id=tavolo_id))


def _rimborsa_alx(conn, uid, importo, motivo, salva_pendente=True):
    u = utente_per_id(conn, uid)
    if not u:
        return False
    importo = int(importo)
    if u["id_alexandria"]:
        st, d = api_alexandria("POST", "/symposium/rimborsa",
                               {"id_telegram": int(u["id_alexandria"]), "importo": importo}, con_chiave=True)
        if not (st == 200 and d and d.get("ok")):
            if salva_pendente:
                esegui(conn, "INSERT INTO rimborsi_pendenti (utente_id, importo, motivo, creato_il) VALUES (?, ?, ?, ?)",
                       (uid, importo, motivo, adesso_it().isoformat()))
            return False
    else:
        if esegui(conn, "SELECT 1 AS ok FROM wallet_alx WHERE utente_id = ?", (uid,)).fetchone():
            esegui(conn, "UPDATE wallet_alx SET saldo = saldo + ? WHERE utente_id = ?", (importo, uid))
        else:
            esegui(conn, "INSERT INTO wallet_alx (utente_id, saldo, creato_il) VALUES (?, ?, ?)",
                   (uid, importo, adesso_it().isoformat()))
        esegui(conn, "INSERT INTO wallet_alx_mov (utente_id, tipo, importo, creato_il) VALUES (?, 'rimborso', ?, ?)",
               (uid, importo, adesso_it().isoformat()))
    esegui(conn, "INSERT INTO movimenti_alx (utente_id, tipo, importo, creato_il) VALUES (?, 'rimborso', ?, ?)",
           (uid, -importo, adesso_it().isoformat()))
    notifica(conn, uid, "wallet", "Portafoglio Stateri", "Ti sono stati restituiti %d stateri: %s." % (importo, motivo), url_for("wallet"))
    return True


def _crea_match(conn, a, b, tavolo_id):
    gia = e_match(conn, a, b)
    for x, y in ((a, b), (b, a)):
        if not esegui(conn, "SELECT 1 AS ok FROM preferiti_utenti WHERE utente_id = ? AND salvato_id = ?", (x, y)).fetchone():
            esegui(conn, "INSERT INTO preferiti_utenti (utente_id, salvato_id) VALUES (?, ?)", (x, y))
    lo, hi = min(a, b), max(a, b)
    if not esegui(conn, "SELECT 1 AS ok FROM match_origine WHERE utente_a = ? AND utente_b = ?", (lo, hi)).fetchone():
        esegui(conn, "INSERT INTO match_origine (utente_a, utente_b, tavolo_id, creato_il) VALUES (?, ?, ?, ?)",
               (lo, hi, tavolo_id, adesso_it().isoformat()))
    if gia:
        return
    t = esegui(conn, "SELECT tema FROM tavoli WHERE id = ?", (tavolo_id,)).fetchone()
    tema = (t["tema"] if t else "") or "il banchetto"
    for x, y in ((a, b), (b, a)):
        notifica(conn, x, "match", tema,
                 "🤝 Hai un match! Vi siete trovati bene al banchetto «" + tema + "»: ora potete scrivervi.",
                 url_for("chat_privata", altro_id=y), y)


def _match_di(altro_id):
    uid = session.get("utente_id")
    if not uid:
        return None
    try:
        conn = get_db()
        if not e_match(conn, uid, altro_id):
            conn.close()
            return None
        lo, hi = min(uid, altro_id), max(uid, altro_id)
        r = esegui(conn, "SELECT t.tema FROM match_origine m JOIN tavoli t ON t.id = m.tavolo_id WHERE m.utente_a = ? AND m.utente_b = ?",
                   (lo, hi)).fetchone()
        conn.close()
        return {"tema": r["tema"] if r else None}
    except Exception:
        return None


app.jinja_env.globals["match_di"] = _match_di


def _classifica_dati(conn, giorni=None):
    ora = adesso_it().replace(tzinfo=None)
    limite = (ora - timedelta(days=giorni)).isoformat(timespec="minutes") if giorni else None
    righe = esegui(conn, """
        SELECT i.utente_id, t.data_ora, t.organizzatore_id
        FROM iscrizioni i JOIN tavoli t ON t.id = i.tavolo_id
        WHERE NOT EXISTS (SELECT 1 FROM assenze a WHERE a.tavolo_id = t.id AND a.utente_id = i.utente_id)
    """).fetchall()
    stat = {}
    for r in righe:
        if not e_concluso(r["data_ora"]):
            continue
        if limite and str(r["data_ora"]) < limite:
            continue
        voce = stat.setdefault(r["utente_id"], {"part": 0, "org": 0})
        if r["organizzatore_id"] == r["utente_id"]:
            voce["org"] += 1
        else:
            voce["part"] += 1
    nval = {}
    if not giorni:
        for r in esegui(conn, "SELECT utente_id, COUNT(*) AS n FROM valutazioni_locale GROUP BY utente_id").fetchall():
            nval[r["utente_id"]] = int(r["n"])
    ass = {r["utente_id"]: int(r["n"]) for r in esegui(
        conn, "SELECT utente_id, COUNT(*) AS n FROM assenze GROUP BY utente_id").fetchall()}
    utenti = {r["id"]: r for r in esegui(conn, """
        SELECT id, nome, foto_url, citta FROM utenti
        WHERE COALESCE(sospeso, 0) = 0 AND COALESCE(in_pausa, 0) = 0 AND COALESCE(classifica_visibile, 1) = 1
    """).fetchall()}
    voci = []
    for uid, st in stat.items():
        u = utenti.get(uid)
        if not u:
            continue
        serate = st["part"] + st["org"]
        punti = st["part"] * 10 + st["org"] * 25 + nval.get(uid, 0) * 5
        if serate >= 30 and st["org"] >= 10 and ass.get(uid, 0) == 0:
            grado = "🌟 Semidivinità"
        elif serate >= 15 and st["org"] >= 5:
            grado = "🔱 Eroe"
        elif st["org"] >= 3:
            grado = "🟣 Simposiarca"
        elif serate >= 5:
            grado = "🔵 Convitato"
        else:
            grado = "🟠 Commensale"
        a = ass.get(uid, 0)
        voci.append({"id": uid, "nome": u["nome"], "foto_url": u["foto_url"], "citta": u["citta"] or "",
                     "punti": punti, "serate": serate, "org": st["org"], "grado": grado,
                     "presenza": round(100 * serate / (serate + a)) if (serate + a) else 100})
    return voci


@app.route("/classifiche")
@login_richiesto
def classifiche():
    uid = session["utente_id"]
    periodo = "mese" if request.args.get("periodo") == "mese" else "sempre"
    conn = get_db()
    io = utente_per_id(conn, uid)
    citta_nome = ((io["citta"] if io else "") or "").strip()
    mia_citta = citta_nome.lower()
    solo_citta = request.args.get("citta") == "1" and bool(mia_citta)
    dati = _classifica_dati(conn, 30 if periodo == "mese" else None)
    sempre = dati if periodo == "sempre" else _classifica_dati(conn, None)
    r = esegui(conn, "SELECT classifica_visibile FROM utenti WHERE id = ?", (uid,)).fetchone()
    visibile = (r is None) or r["classifica_visibile"] is None or int(r["classifica_visibile"]) == 1
    conn.close()

    def filtra(v):
        return [x for x in v if not solo_citta or x["citta"].strip().lower() == mia_citta]

    dati = filtra(dati)
    sempre = filtra(sempre)
    punti = sorted(dati, key=lambda x: (-x["punti"], x["nome"] or ""))
    organizzatori = sorted([x for x in dati if x["org"] > 0], key=lambda x: (-x["org"], -x["punti"]))
    affidabili = sorted([x for x in sempre if x["serate"] >= 3], key=lambda x: (-x["presenza"], -x["serate"]))
    mia_pos = next((i + 1 for i, x in enumerate(punti) if x["id"] == uid), None)
    return render_template("classifiche.html", punti=punti[:10], organizzatori=organizzatori[:10],
                           affidabili=affidabili[:10], mia_pos=mia_pos, totale=len(punti), periodo=periodo,
                           solo_citta=solo_citta, citta_nome=citta_nome, visibile=visibile, uid=uid)


@app.route("/classifiche/visibilita", methods=["POST"])
@login_richiesto
def classifiche_visibilita():
    valore = 1 if request.form.get("visibile") == "1" else 0
    conn = get_db()
    esegui(conn, "UPDATE utenti SET classifica_visibile = ? WHERE id = ?", (valore, session["utente_id"]))
    conn.commit()
    conn.close()
    flash("Ora compari nelle classifiche." if valore else "Non compari più nelle classifiche.")
    return redirect(url_for("classifiche"))


def _semaforo(uid):
    try:
        conn = get_db()
        ass = int(esegui(conn, "SELECT COUNT(*) AS n FROM assenze WHERE utente_id = ?", (uid,)).fetchone()["n"])
        righe = esegui(conn, """
            SELECT t.data_ora FROM iscrizioni i JOIN tavoli t ON t.id = i.tavolo_id
            WHERE i.utente_id = ?
              AND NOT EXISTS (SELECT 1 FROM assenze a WHERE a.tavolo_id = t.id AND a.utente_id = i.utente_id)
        """, (uid,)).fetchall()
        conn.close()
        serate = sum(1 for r in righe if e_concluso(r["data_ora"]))
    except Exception:
        return {"icona": "⚪", "testo": "Nuovo"}
    tot = serate + ass
    if tot == 0:
        return {"icona": "⚪", "testo": "Nuovo"}
    if ass == 0:
        return {"icona": "🟢", "testo": "Alta affidabilità"}
    if ass / tot <= 0.2:
        return {"icona": "🟠", "testo": "Affidabilità media"}
    return {"icona": "🔴", "testo": "Affidabilità bassa"}


app.jinja_env.globals["semaforo"] = _semaforo


@app.route("/tavolo/<int:tavolo_id>/escludi/<int:utente>", methods=["POST"])
@login_richiesto
def escludi_partecipante(tavolo_id, utente):
    uid = session["utente_id"]
    conn = get_db()
    t = esegui(conn, "SELECT organizzatore_id, tema, data_ora FROM tavoli WHERE id = ?", (tavolo_id,)).fetchone()
    if not t or t["organizzatore_id"] != uid:
        conn.close()
        abort(403)
    if utente == uid or not e_iscritto(conn, tavolo_id, utente):
        conn.close()
        flash("Questa persona non è tra i partecipanti.")
        return redirect(url_for("dettaglio_tavolo", tavolo_id=tavolo_id))
    if e_concluso(t["data_ora"]):
        conn.close()
        flash("Il banchetto è concluso: non puoi più togliere partecipanti.")
        return redirect(url_for("dettaglio_tavolo", tavolo_id=tavolo_id))
    if _semaforo(utente)["icona"] not in ("🟠", "🔴"):
        conn.close()
        flash("Puoi togliere solo chi ha un'affidabilità media o bassa.")
        return redirect(url_for("dettaglio_tavolo", tavolo_id=tavolo_id))
    esegui(conn, "DELETE FROM iscrizioni WHERE tavolo_id = ? AND utente_id = ?", (tavolo_id, utente))
    esegui(conn, "DELETE FROM ospiti_tavolo WHERE tavolo_id = ? AND utente_id = ?", (tavolo_id, utente))
    notifica(conn, utente, "annullo", t["tema"],
             "L'organizzatore ti ha tolto dal banchetto «" + (t["tema"] or "") + "».",
             url_for("dettaglio_tavolo", tavolo_id=tavolo_id), uid)
    promuovi_coda(conn, tavolo_id)
    conn.commit()
    conn.close()
    flash("Partecipante tolto: il posto è di nuovo libero.")
    return redirect(url_for("dettaglio_tavolo", tavolo_id=tavolo_id))


ARCHETIPI = [
    ("filosofo", "🏛️ Il Filosofo"), ("poeta", "📜 Il Poeta"), ("guerriero", "🛡️ Il Guerriero"),
    ("viaggiatore", "⛵ Il Viaggiatore"), ("buongustaio", "🍇 Il Buongustaio"), ("anfitrione", "🔥 L'Anfitrione"),
    ("musicista", "🎶 Il Musicista"), ("stratega", "🦉 Lo Stratega"),
    ("saggio", "🕯️ Il Saggio"), ("stoico", "🗿 Lo Stoico"), ("epicureo", "🍷 L'Epicureo"),
    ("lupo", "🐺 Il Lupo Solitario"), ("eremita", "🏕️ L'Eremita"), ("satiro", "🐐 Il Satiro Danzante"),
]
ARCHETIPI += [x for x in [
    ("lupo", "🐺 Il Lupo Solitario"), ("eremita", "🏕️ L'Eremita"), ("satiro", "🐐 Il Satiro Danzante"),
    ("eterea", "✨ L'Eterea"), ("matrona", "🏺 La Matrona"), ("vestale", "🪔 La Vestale"), ("danzatrice", "💃 La Danzatrice"),
] if x[0] not in dict(ARCHETIPI)]
MUSE = [
    ("calliope", "🪶", "Calliope", "poesia epica"), ("clio", "📚", "Clio", "storia"), ("erato", "💌", "Erato", "poesia d'amore"),
    ("euterpe", "🎵", "Euterpe", "musica"), ("melpomene", "🎭", "Melpomene", "tragedia"), ("polimnia", "🕊️", "Polimnia", "inni sacri"),
    ("talia", "🃏", "Talia", "commedia"), ("tersicore", "🩰", "Tersicore", "danza"), ("urania", "🔭", "Urania", "astronomia"),
]
ARCHETIPI += [x for x in [("artista", "🎨 L'Artista")] if x[0] not in dict(ARCHETIPI)]
ARCHETIPI += [("musa_" + k, em + " Devoto/a a " + nome + " (" + ambito + ")") for k, em, nome, ambito in MUSE if ("musa_" + k) not in dict(ARCHETIPI)]


def archetipo_label(slug, genere=None):
    for k, em, nome, ambito in MUSE:
        if slug == "musa_" + k:
            pref = "Figlia di" if genere == "donna" else ("Figlio di" if genere == "uomo" else "Devoto/a a")
            return em + " " + pref + " " + nome + " (" + ambito + ")"
    return dict(ARCHETIPI).get(slug)


app.jinja_env.globals["archetipo_label"] = archetipo_label
app.jinja_env.globals["ARCHETIPI"] = ARCHETIPI


def _segno(data_nascita):
    try:
        d = datetime.strptime(str(data_nascita)[:10], "%Y-%m-%d")
    except (TypeError, ValueError):
        return None
    m, g = d.month, d.day
    tabella = [
        (1, 20, "♑ Capricorno"), (2, 19, "♒ Acquario"), (3, 20, "♓ Pesci"), (4, 20, "♈ Ariete"),
        (5, 21, "♉ Toro"), (6, 21, "♊ Gemelli"), (7, 22, "♋ Cancro"), (8, 23, "♌ Leone"),
        (9, 23, "♍ Vergine"), (10, 23, "♎ Bilancia"), (11, 22, "♏ Scorpione"), (12, 22, "♐ Sagittario"),
    ]
    for mese, giorno, nome in tabella:
        if m == mese and g <= giorno:
            return nome
        if m == mese - 1 + 1 and False:
            return nome
    return "♑ Capricorno" if (m == 12 and g >= 22) else tabella[m - 1][2] if g <= tabella[m - 1][1] else tabella[m % 12][2]


def _profilo_extra(uid):
    vuoto = {"segno": None, "instagram": None, "archetipo": None, "nascita": None}
    try:
        conn = get_db()
        r = esegui(conn, "SELECT data_nascita, instagram, archetipo, genere, mostra_segno, mostra_nascita FROM utenti WHERE id = ?", (uid,)).fetchone()
        conn.close()
        if not r:
            return vuoto
        etichette = dict(ARCHETIPI)
        nascita = None
        if r["mostra_nascita"] and r["data_nascita"]:
            try:
                nascita = date.fromisoformat(str(r["data_nascita"])[:10]).strftime("%d/%m/%Y")
            except ValueError:
                nascita = None
        return {
            "nascita": nascita,
            "segno": _segno(r["data_nascita"]) if r["mostra_segno"] else None,
            "instagram": (r["instagram"] or "").strip() or None,
            "archetipo": " · ".join(archetipo_label(x, r["genere"]) for x in (r["archetipo"] or "").split(",") if x in etichette) or None,
        }
    except Exception:
        return vuoto


app.jinja_env.globals["profilo_extra"] = _profilo_extra


def _alx_wallet_stats(conn):
    def uno(sql):
        try:
            r = esegui(conn, sql).fetchone()
            return int(r["n"] or 0)
        except Exception:
            return 0

    return {
        "alx_circolazione": uno("SELECT COALESCE(SUM(saldo), 0) AS n FROM wallet_alx"),
        "alx_assegnati": uno("SELECT COALESCE(SUM(importo), 0) AS n FROM wallet_alx_mov WHERE tipo = 'ricarica'"),
        "alx_rimborsati": uno("SELECT COALESCE(SUM(importo), 0) AS n FROM wallet_alx_mov WHERE tipo = 'rimborso'"),
        "rimborsi_coda": uno("SELECT COUNT(*) AS n FROM rimborsi_pendenti"),
        "wallet_aperti": uno("SELECT COUNT(*) AS n FROM wallet_alx"),
        "wallet_con_saldo": uno("SELECT COUNT(*) AS n FROM wallet_alx WHERE saldo > 0"),
    }


def partner_di(tavolo_id):
    try:
        conn = get_db()
        r = esegui(conn, "SELECT l.partner, l.sconto FROM tavoli t JOIN locali l ON l.id = t.locale_id WHERE t.id = ?",
                   (tavolo_id,)).fetchone()
        conn.close()
        if r and r["partner"]:
            return {"sconto": (r["sconto"] or "").strip()}
    except Exception:
        pass
    return None


app.jinja_env.globals["partner_di"] = partner_di


def _locali_admin(conn):
    try:
        partner = esegui(conn, "SELECT nome, sconto FROM locali WHERE partner = 1 ORDER BY nome").fetchall()
        ric = esegui(conn, "SELECT nome_locale, citta, referente, email, telefono, messaggio, creato_il "
                           "FROM richieste_locali ORDER BY id DESC LIMIT 20").fetchall()
        return {"partner_elenco": [dict(r) for r in partner], "richieste_locali": [dict(r) for r in ric]}
    except Exception:
        return {"partner_elenco": [], "richieste_locali": []}


def _avvisa_admin_locale(dati):
    try:
        import html as _h
        dest = os.environ.get("ADMIN_EMAIL", "").strip()
        if not dest:
            return
        corpo = "".join("<p><strong>%s</strong>: %s</p>" % (k, _h.escape(v or "")) for k, v in dati)
        api_alexandria("POST", "/symposium/invia-email",
                       {"destinatario": dest, "oggetto": "Symposium: nuova richiesta da un locale", "html": corpo},
                       con_chiave=True)
    except Exception:
        pass


@app.route("/hai-un-locale", methods=["GET", "POST"])
def locale_contatto():
    if request.method == "POST":
        if request.form.get("sito_web"):
            return redirect(url_for("locale_contatto"))
        nome = request.form.get("nome_locale", "").strip()[:120]
        citta = request.form.get("citta", "").strip()[:80]
        referente = request.form.get("referente", "").strip()[:80]
        email = request.form.get("email", "").strip()[:120]
        telefono = request.form.get("telefono", "").strip()[:40]
        messaggio = request.form.get("messaggio", "").strip()[:800]
        if not nome or "@" not in email or request.form.get("consenso") != "1":
            flash("Compila almeno il nome del locale e un'email valida, e accetta il trattamento dei dati.")
            return redirect(url_for("locale_contatto"))
        conn = get_db()
        recenti = int(esegui(conn, "SELECT COUNT(*) AS n FROM richieste_locali WHERE creato_il > ?",
                             ((adesso_it() - timedelta(hours=1)).isoformat(),)).fetchone()["n"])
        if recenti >= 20:
            conn.close()
            flash("Troppe richieste in questo momento: riprova tra un'ora.")
            return redirect(url_for("locale_contatto"))
        esegui(conn, "INSERT INTO richieste_locali (nome_locale, citta, referente, email, telefono, messaggio, creato_il) "
                     "VALUES (?, ?, ?, ?, ?, ?, ?)", (nome, citta, referente, email, telefono, messaggio, adesso_it().isoformat()))
        conn.commit()
        conn.close()
        _avvisa_admin_locale([("Locale", nome), ("Città", citta), ("Referente", referente), ("Email", email),
                              ("Telefono", telefono), ("Messaggio", messaggio)])
        flash("Grazie! Ti ricontatteremo presto.")
        return redirect(url_for("locale_contatto"))
    return render_template("locale_contatto.html")


@app.route("/admin/partner", methods=["POST"])
@solo_admin
def admin_partner():
    nome = request.form.get("nome", "").strip()[:120]
    sconto = request.form.get("sconto", "").strip()[:80]
    azione = request.form.get("azione", "")
    if not nome:
        flash("Scrivi il nome del locale.")
        return redirect(url_for("admin"))
    conn = get_db()
    esiste = int(esegui(conn, "SELECT COUNT(*) AS n FROM locali WHERE LOWER(nome) = LOWER(?)", (nome,)).fetchone()["n"])
    if azione == "togli":
        esegui(conn, "UPDATE locali SET partner = 0, sconto = NULL WHERE LOWER(nome) = LOWER(?)", (nome,))
        flash("Locale tolto dai partner.")
    else:
        if esiste:
            esegui(conn, "UPDATE locali SET partner = 1, sconto = ? WHERE LOWER(nome) = LOWER(?)", (sconto, nome))
        else:
            esegui(conn, "INSERT INTO locali (nome, indirizzo, partner, sconto) VALUES (?, '', 1, ?)", (nome, sconto))
        flash("Locale segnato come partner.")
    conn.commit()
    conn.close()
    return redirect(url_for("admin"))


def evidenza_info(tavolo_id):
    uid = session.get("utente_id")
    try:
        conn = get_db()
        t = esegui(conn, "SELECT organizzatore_id, data_ora, in_evidenza_fino FROM tavoli WHERE id = ?", (tavolo_id,)).fetchone()
        prezzo = prezzo_alx(conn, "prezzo_evidenza", 50)
        costa = pagamento_attivo(conn)
        conn.close()
        if not t:
            return None
        ora = adesso_it().replace(tzinfo=None).isoformat(timespec="minutes")
        attiva = bool(t["in_evidenza_fino"]) and str(t["in_evidenza_fino"]) > ora
        puo = bool(uid) and t["organizzatore_id"] == uid and str(t["data_ora"]) > ora and not attiva
        return {"attiva": attiva, "fino": str(t["in_evidenza_fino"])[:10] if attiva else "",
                "puo": puo, "prezzo": int(prezzo) if costa else 0}
    except Exception:
        return None


app.jinja_env.globals["evidenza_info"] = evidenza_info


@app.route("/tavolo/<int:tavolo_id>/evidenza", methods=["POST"])
@login_richiesto
def evidenza_tavolo(tavolo_id):
    uid = session["utente_id"]
    inf = evidenza_info(tavolo_id)
    if not inf or not inf["puo"]:
        flash("Puoi mettere in evidenza solo un tuo banchetto futuro che non lo sia già.")
        return redirect(url_for("dettaglio_tavolo", tavolo_id=tavolo_id))
    conn = get_db()
    if inf["prezzo"] > 0:
        ok, msg = spendi_alx(conn, uid, inf["prezzo"], "evidenza")
        if not ok:
            conn.close()
            flash(msg)
            return redirect(url_for("dettaglio_tavolo", tavolo_id=tavolo_id))
    fino = (adesso_it().replace(tzinfo=None) + timedelta(days=3)).isoformat(timespec="minutes")
    esegui(conn, "UPDATE tavoli SET in_evidenza_fino = ? WHERE id = ?", (fino, tavolo_id))
    conn.commit()
    conn.close()
    flash("Il tuo banchetto è in evidenza per 3 giorni.")
    return redirect(url_for("dettaglio_tavolo", tavolo_id=tavolo_id))


app.config.update(
    SESSION_COOKIE_SAMESITE="Lax",
    SESSION_COOKIE_HTTPONLY=True,
    SESSION_COOKIE_SECURE=bool(os.environ.get("RENDER")),
)


@app.after_request
def intestazioni_sicurezza(risposta):
    risposta.headers.setdefault("X-Content-Type-Options", "nosniff")
    risposta.headers.setdefault("X-Frame-Options", "SAMEORIGIN")
    risposta.headers.setdefault("Referrer-Policy", "strict-origin-when-cross-origin")
    risposta.headers.setdefault("Permissions-Policy", "geolocation=(self), camera=(), microphone=()")
    if os.environ.get("RENDER"):
        risposta.headers.setdefault("Strict-Transport-Security", "max-age=31536000")
    return risposta


@app.route("/.well-known/assetlinks.json")
def assetlinks():
    pacchetto = os.environ.get("ANDROID_PACKAGE", "").strip()
    impronte = [x.strip() for x in os.environ.get("ANDROID_SHA256", "").split(",") if x.strip()]
    if not pacchetto or not impronte:
        return jsonify([])
    return jsonify([{
        "relation": ["delegate_permission/common.handle_all_urls"],
        "target": {"namespace": "android_app", "package_name": pacchetto, "sha256_cert_fingerprints": impronte},
    }])


DESCRIZIONI_SERVIZI = {
    "SECRET_KEY": "chiave segreta degli accessi (obbligatoria)",
    "FACEBOOK_APP_SECRET": "chiave segreta di Facebook Login",
    "DATABASE_URL": "database permanente dei dati (obbligatoria)",
    "ALEXANDRIA_API_URL": "indirizzo di Alexandria: ALX, email, password dimenticata",
    "ALEXANDRIA_API_KEY": "chiave di collegamento con Alexandria",
    "GOOGLE_PLACES_KEY": "foto dei locali da Google",
    "GOOGLE_OAUTH_CLIENT_ID": "accesso con Google (ID client)",
    "GOOGLE_OAUTH_CLIENT_SECRET": "accesso con Google (segreto)",
    "ADMIN_EMAIL": "email dell'amministratore (richieste dei locali, accesso dal pannello)",
    "ADMIN_SSO_SECRET": "accesso al pannello dal sito di Alexandria",
    "CONTATTO_EMAIL": "contatto mostrato nella Privacy",
    "PLAYSTORE_URL": "link all'app su Google Play",
    "ANDROID_PACKAGE": "identificativo dell'app Android",
    "ANDROID_SHA256": "impronta di firma dell'app Android",
}


def _servizi_collegati():
    import re as _r
    try:
        src = open(os.path.abspath(__file__), encoding="utf-8").read()
    except Exception:
        return []
    nomi = set(_r.findall(r'os\.environ\.get\(\s*"([A-Z][A-Z0-9_]+)"', src))
    nomi -= {"RENDER", "PORT", "PYTHON_VERSION", "RENDER_EXTERNAL_URL"}
    nomi |= set(DESCRIZIONI_SERVIZI)
    risultato = []
    for nome in sorted(nomi, key=lambda n: (n not in DESCRIZIONI_SERVIZI, n)):
        risultato.append({"nome": nome, "descr": DESCRIZIONI_SERVIZI.get(nome, "usata dall'app"),
                          "impostata": bool(os.environ.get(nome, "").strip())})
    return risultato


PAGINA_ERRORE = """<!DOCTYPE html>
<html lang="it"><head><meta charset="UTF-8"><meta name="viewport" content="width=device-width, initial-scale=1.0">
<title>@T@ - Symposium</title><link rel="stylesheet" href="/static/css/style.css"><meta name="theme-color" content="#0d2a78"></head>
<body><header><h1><a class="logo-link" href="/">Symposium</a></h1></header>
<main><h3 class="titolo-sezione">@T@</h3><p class="nota nota-errore">@X@</p>
<p><a class="btn-nuovo" href="/">Vai alla pagina iniziale</a></p></main></body></html>"""


def _gestore_errore(codice, titolo, testo):
    def gestore(e):
        return PAGINA_ERRORE.replace("@T@", titolo).replace("@X@", testo), codice
    return gestore


for _c, _t, _x in ((403, "Accesso negato", "Non hai i permessi per aprire questa pagina."),
                   (404, "Pagina non trovata", "L'indirizzo non esiste o il banchetto è stato eliminato."),
                   (500, "Qualcosa è andato storto", "Si è verificato un problema: riprova tra qualche istante.")):
    app.register_error_handler(_c, _gestore_errore(_c, _t, _x))


PAGINE_PUBBLICHE = ("/benvenuto", "/hai-un-locale", "/privacy", "/termini", "/faq", "/sicurezza-minori")


@app.route("/robots.txt")
def robots():
    from flask import Response as _Resp
    corpo = "User-agent: *\nAllow: /\nSitemap: " + request.url_root.replace("http://", "https://").rstrip("/") + "/sitemap.xml\n"
    return _Resp(corpo, mimetype="text/plain")


@app.route("/sitemap.xml")
def sitemap():
    from flask import Response as _Resp
    base = request.url_root.replace("http://", "https://").rstrip("/")
    righe = "".join("<url><loc>" + base + u + "</loc></url>" for u in PAGINE_PUBBLICHE)
    corpo = '<?xml version="1.0" encoding="UTF-8"?><urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">' + righe + "</urlset>"
    return _Resp(corpo, mimetype="application/xml")


@app.after_request
def non_indicizzare_aree_private(risposta):
    # Le pagine private restano accessibili al crawler ma con noindex: così Google le toglie dall'indice.
    if request.path not in PAGINE_PUBBLICHE and request.path not in ("/", "/robots.txt", "/sitemap.xml"):
        risposta.headers["X-Robots-Tag"] = "noindex, nofollow"
    return risposta


@app.after_request
def meta_condivisione(risposta):
    try:
        if risposta.status_code != 200 or risposta.mimetype != "text/html":
            return risposta
        testo = risposta.get_data(as_text=True)
        if "og:title" in testo or "<head>" not in testo:
            return risposta
        import html as _h
        import re as _r
        m = _r.search(r"<title>(.*?)</title>", testo, _r.S)
        titolo = _h.escape(_h.unescape(m.group(1).strip())) if m else "Symposium"
        base = request.url_root.rstrip("/")
        if base.startswith("http://") and "localhost" not in base and "127.0.0.1" not in base:
            base = "https://" + base[len("http://"):]
        meta = (
            '<meta property="og:site_name" content="Symposium">'
            '<meta property="og:type" content="website">'
            '<meta property="og:title" content="' + titolo + '">'
            '<meta property="og:description" content="Banchetti con persone nuove: scegli un banchetto vicino a te o creane uno.">'
            '<meta property="og:image" content="' + base + '/static/icons/icon-512.png">'
            '<meta name="twitter:card" content="summary">'
        )
        risposta.set_data(testo.replace("<head>", "<head>\n    " + meta, 1))
    except Exception:
        pass
    return risposta


SCRIPT_NAV = """<script>
document.addEventListener("DOMContentLoaded", function () {
    var n = document.querySelector(".nav-utente");
    if (!n || document.querySelector(".nav-toggle")) { return; }
    var b = document.createElement("button");
    b.type = "button";
    b.className = "btn-piccolo nav-toggle";
    b.textContent = "☰ Menu";
    n.parentNode.insertBefore(b, n);
    n.classList.add("nav-chiuso");
    b.onclick = function () { n.classList.toggle("nav-chiuso"); };
});
</script>"""


@app.after_request
def barra_utente(risposta):
    try:
        uid = session.get("utente_id")
        if (not uid or risposta.status_code != 200 or risposta.mimetype != "text/html"
                or request.endpoint in (None, "static", "accedi", "registrati", "esci",
                                        "verifica_email_pagina", "reinvia_verifica")):
            return risposta
        testo = risposta.get_data(as_text=True)
        if "barra-utente" in testo:
            return risposta
        import html as _h
        import re as _r
        m = _r.search(r"<body[^>]*>", testo)
        if not m:
            return risposta
        conn = get_db()
        u = esegui(conn, "SELECT nome, foto_url FROM utenti WHERE id = ?", (uid,)).fetchone()
        conn.close()
        if not u:
            return risposta
        nome = _h.escape(u["nome"] or "")
        iniz = _h.escape((u["nome"] or "?")[:1].upper())
        foto = (u["foto_url"] or "").strip()
        if foto:
            avatar = '<img class="bu-foto" src="' + _h.escape(foto, quote=True) + '" alt="">'
            azione = ""
        else:
            avatar = '<span class="bu-foto bu-iniz">' + iniz + '</span>'
            azione = '<a class="bu-foto-manca" href="' + url_for("modifica_profilo") + '">📷 Aggiungi la foto</a>'
        link_profilo = url_for("profilo_utente", utente_id=uid)
        html = ('<div id="barra-utente"><a class="bu-sx" href="' + link_profilo + '">'
                + avatar + '<span class="bu-nome">' + nome + '</span></a>' + azione
                + '<span class="bu-dx"><a href="' + url_for("home") + '">🏠 Home</a><a href="' + url_for("impostazioni") + '" aria-label="Impostazioni" title="Impostazioni">⚙️</a><a href="' + link_profilo + '">Profilo</a>'
                + '<a href="' + url_for("esci") + '">Esci</a></span></div>' + SCRIPT_NAV)
        risposta.set_data(testo[:m.end()] + html + testo[m.end():])
    except Exception:
        pass
    return risposta


@app.after_request
def script_upload_foto(risposta):
    try:
        if risposta.status_code != 200 or risposta.mimetype != "text/html":
            return risposta
        testo = risposta.get_data(as_text=True)
        if 'type="file"' in testo and "upload-foto.js" not in testo and "</body>" in testo:
            risposta.set_data(testo.replace("</body>", '<script src="/static/js/upload-foto.js?v=1" defer></script></body>', 1))
    except Exception:
        pass
    return risposta


SCRIPT_PROTEZIONE = """<script>
(function () {
    var TAG = ["IMG", "VIDEO", "AUDIO", "CANVAS"];
    function bloccaMedia(e) {
        var t = e.target;
        if (t && TAG.indexOf(t.tagName) !== -1) { e.preventDefault(); }
    }
    document.addEventListener("contextmenu", bloccaMedia);
    document.addEventListener("dragstart", bloccaMedia);
    window.addEventListener("keydown", function (e) {
        if ((e.ctrlKey || e.metaKey) && "ps".indexOf(e.key.toLowerCase()) !== -1) { e.preventDefault(); }
    });
    window.addEventListener("keyup", function (e) {
        if (e.key === "PrintScreen") {
            try { navigator.clipboard.writeText(" "); } catch (err) {}
            var d = document.createElement("div");
            d.style.cssText = "position:fixed;inset:0;z-index:99999;background:#0d2a78";
            document.body.appendChild(d);
            setTimeout(function () { d.remove(); }, 1500);
        }
    });
    var st = document.createElement("style");
    st.textContent = "@media print { body { display: none !important; } } img { -webkit-user-drag: none; }";
    document.head.appendChild(st);
})();
</script>"""


@app.after_request
def protezione_contenuti(risposta):
    try:
        if risposta.status_code != 200 or risposta.mimetype != "text/html":
            return risposta
        if request.endpoint in (None, "static") or request.path.startswith("/admin"):
            return risposta
        testo = risposta.get_data(as_text=True)
        i = testo.rfind("</body>")
        if i == -1 or "PrintScreen" in testo:
            return risposta
        risposta.set_data(testo[:i] + SCRIPT_PROTEZIONE + testo[i:])
    except Exception:
        pass
    return risposta


@app.route("/miei-tavoli")
@login_richiesto
def miei_tavoli():
    utente_id = session["utente_id"]
    conn = get_db()
    tavoli = esegui(conn, """
        SELECT t.id, t.tema, t.data_ora, t.posti_totali, t.citta, t.organizzatore_id, t.foto_url,
               l.nome AS locale_nome,
               (SELECT COUNT(*) FROM iscrizioni x WHERE x.tavolo_id = t.id) AS iscritti
        FROM tavoli t
        JOIN iscrizioni i ON i.tavolo_id = t.id AND i.utente_id = ?
        LEFT JOIN locali l ON t.locale_id = l.id
        ORDER BY t.data_ora ASC
    """, (utente_id,)).fetchall()
    conn.close()

    organizzati = [t for t in tavoli if t["organizzatore_id"] == utente_id]
    partecipo = [t for t in tavoli if t["organizzatore_id"] != utente_id]
    return render_template("miei_tavoli.html", organizzati=organizzati, partecipo=partecipo)


@app.route("/tavolo/<int:tavolo_id>")
def dettaglio_tavolo(tavolo_id):
    conn = get_db()
    tavolo = esegui(conn, """
        SELECT t.id, t.tema, t.data_ora, t.obiettivo, t.posti_totali, t.organizzatore_id,
               t.citta, t.descrizione, t.min_partecipanti, t.eta_min, t.eta_max, t.foto_url,
               t.locale_id, t.lat, t.lng, t.a_casa, t.indirizzo_casa, t.mood,
               l.nome AS locale_nome,
               u.nome AS organizzatore_nome,
               u.foto_url AS organizzatore_foto,
               (SELECT COUNT(*) FROM valutazioni_locale v WHERE v.locale_id = t.locale_id) AS voti_locale,
               (SELECT COALESCE(SUM(v.voto), 0) FROM valutazioni_locale v WHERE v.locale_id = t.locale_id) AS voti_pos
        FROM tavoli t
        LEFT JOIN locali l ON t.locale_id = l.id
        LEFT JOIN utenti u ON t.organizzatore_id = u.id
        WHERE t.id = ?
    """, (tavolo_id,)).fetchone()

    if not tavolo:
        conn.close()
        abort(404)

    righe = esegui(conn, """
        SELECT u.id, u.nome, u.interessi, u.data_nascita, u.citta, u.foto_url
        FROM iscrizioni i
        JOIN utenti u ON i.utente_id = u.id
        WHERE i.tavolo_id = ?
        ORDER BY i.id ASC
    """, (tavolo_id,)).fetchall()

    assenti = {r["utente_id"] for r in esegui(conn, "SELECT utente_id FROM assenze WHERE tavolo_id = ?", (tavolo_id,)).fetchall()}

    uid = session.get("utente_id")
    mio_voto = None
    if uid:
        r = esegui(conn, "SELECT voto FROM valutazioni_locale WHERE tavolo_id = ? AND utente_id = ?", (tavolo_id, uid)).fetchone()
        mio_voto = r["voto"] if r else None

    stat_criteri = []
    prezzo_top = None
    if tavolo["locale_id"]:
        rr = esegui(conn, """
            SELECT c.criterio AS criterio, COUNT(*) AS n, COALESCE(SUM(c.voto), 0) AS pos
            FROM valutazioni_criteri c
            JOIN tavoli t ON t.id = c.tavolo_id
            WHERE t.locale_id = ?
            GROUP BY c.criterio
        """, (tavolo["locale_id"],)).fetchall()
        per = {r["criterio"]: (int(r["n"]), int(r["pos"])) for r in rr}
        for chiave, etichetta in CRITERI:
            if chiave in per:
                n, pos = per[chiave]
                stat_criteri.append({"etichetta": etichetta, "perc": int(round(pos * 100 / n)), "n": n})
        rp = esegui(conn, """
            SELECT fascia_prezzo, COUNT(*) AS n
            FROM valutazioni_locale
            WHERE locale_id = ? AND fascia_prezzo IS NOT NULL
            GROUP BY fascia_prezzo
            ORDER BY n DESC
            LIMIT 1
        """, (tavolo["locale_id"],)).fetchone()
        if rp:
            prezzo_top = dict(PREZZI).get(rp["fascia_prezzo"])

    io = utente_per_id(conn, uid)
    conn.close()

    miei = set_interessi(io["interessi"]) if io else set()
    partecipanti = []
    for r in righe:
        p = dict(r)
        p["in_comune"] = len(miei & set_interessi(p["interessi"]))
        p["eta"] = eta_da(p["data_nascita"])
        p["assente"] = p["id"] in assenti
        p["badge"] = info_badge(p["id"])["badge_principale"]
        partecipanti.append(p)

    eta_list = [p["eta"] for p in partecipanti if p["eta"] is not None]
    range_eta = (min(eta_list), max(eta_list)) if eta_list else None
    eta_media = round(sum(eta_list) / len(eta_list)) if eta_list else None

    _altri = set()
    for _p in partecipanti:
        if _p["id"] != uid:
            _altri |= set_interessi(_p["interessi"])
    interessi_comuni = sorted(miei & _altri)
    perc_posti = int(min(100, len(partecipanti) * 100 / tavolo["posti_totali"])) if tavolo["posti_totali"] else 0
    km_da_te = None
    _pos = pos_da_cookie()
    if _pos and tavolo["lat"] and tavolo["lng"]:
        km_da_te = round(distanza_km(_pos[0], _pos[1], tavolo["lat"], tavolo["lng"]), 1)

    gia_iscritto = any(p["id"] == uid for p in partecipanti)
    sono_organizzatore = uid == tavolo["organizzatore_id"]
    completo = len(partecipanti) >= tavolo["posti_totali"]
    confermato = bool(tavolo["min_partecipanti"] and len(partecipanti) >= tavolo["min_partecipanti"])
    concluso = e_concluso(tavolo["data_ora"])
    sono_assente = uid in assenti
    puo_valutare = bool(concluso and gia_iscritto and not sono_assente and mio_voto is None)
    indirizzo_visibile = ""
    if tavolo["a_casa"] and (gia_iscritto or sono_organizzatore):
        indirizzo_visibile = tavolo["indirizzo_casa"] or ""

    return render_template(
        "tavolo.html",
        indirizzo_visibile=indirizzo_visibile,
        tavolo=tavolo,
        partecipanti=partecipanti,
        gia_iscritto=gia_iscritto,
        sono_organizzatore=sono_organizzatore,
        completo=completo,
        confermato=confermato,
        range_eta=range_eta,
        eta_media=eta_media,
        concluso=concluso,
        puo_valutare=puo_valutare,
        mio_voto=mio_voto,
        stat_criteri=stat_criteri,
        interessi_comuni=interessi_comuni,
        perc_posti=perc_posti,
        km_da_te=km_da_te,
        prezzo_top=prezzo_top,
        **stato_preferiti(tavolo_id, tavolo["locale_id"]),
        **dati_richieste(tavolo_id),
    )


def altri_presenti(conn, tavolo_id, uid):
    return esegui(conn, """
        SELECT u.id, u.nome, u.foto_url
        FROM iscrizioni i
        JOIN utenti u ON u.id = i.utente_id
        WHERE i.tavolo_id = ? AND i.utente_id != ?
          AND i.utente_id NOT IN (SELECT utente_id FROM assenze WHERE tavolo_id = ?)
        ORDER BY i.id ASC
    """, (tavolo_id, uid, tavolo_id)).fetchall()


def controlla_feedback(conn, tavolo_id, uid):
    tavolo = esegui(conn, """
        SELECT t.id, t.tema, t.data_ora, t.locale_id, l.nome AS locale_nome
        FROM tavoli t LEFT JOIN locali l ON l.id = t.locale_id
        WHERE t.id = ?
    """, (tavolo_id,)).fetchone()
    if not tavolo:
        abort(404)
    if not e_iscritto(conn, tavolo_id, uid):
        abort(403)
    if not e_concluso(tavolo["data_ora"]):
        return tavolo, "Potrai valutare la serata quando sarà conclusa."
    if esegui(conn, "SELECT 1 AS ok FROM assenze WHERE tavolo_id = ? AND utente_id = ?", (tavolo_id, uid)).fetchone():
        return tavolo, "Risulti assente a questa serata: non puoi valutarla."
    if esegui(conn, "SELECT 1 AS ok FROM valutazioni_locale WHERE tavolo_id = ? AND utente_id = ?", (tavolo_id, uid)).fetchone():
        return tavolo, "Hai già valutato questa serata."
    return tavolo, None


@app.route("/tavolo/<int:tavolo_id>/feedback", methods=["GET", "POST"])
@login_richiesto
def feedback_tavolo(tavolo_id):
    uid = session["utente_id"]
    conn = get_db()
    tavolo, errore = controlla_feedback(conn, tavolo_id, uid)
    if errore:
        conn.close()
        flash(errore)
        return redirect(url_for("dettaglio_tavolo", tavolo_id=tavolo_id))

    altri = [dict(r) for r in altri_presenti(conn, tavolo_id, uid)]

    if request.method == "POST":
        complessivo = request.form.get("complessivo")
        prezzo = request.form.get("prezzo")
        if complessivo not in ("0", "1") or prezzo not in dict(PREZZI):
            conn.close()
            flash("Rispondi alla valutazione complessiva del locale e alla fascia di prezzo.")
            return redirect(url_for("feedback_tavolo", tavolo_id=tavolo_id))

        try:
            esegui(conn, """
                INSERT INTO valutazioni_locale (tavolo_id, utente_id, locale_id, voto, creato_il, fascia_prezzo)
                VALUES (?, ?, ?, ?, ?, ?)
            """, (tavolo_id, uid, tavolo["locale_id"], int(complessivo), datetime.now().isoformat(), prezzo))
        except IntegrityError:
            conn.rollback()
            conn.close()
            flash("Hai già valutato questa serata.")
            return redirect(url_for("dettaglio_tavolo", tavolo_id=tavolo_id))

        _kf = "fb%d" % tavolo_id
        if not esegui(conn, "SELECT 1 AS ok FROM premi_traguardi WHERE utente_id = ? AND chiave = ?", (uid, _kf)).fetchone():
            esegui(conn, "INSERT INTO premi_traguardi (utente_id, chiave, importo, creato_il) VALUES (?, ?, ?, ?)",
                   (uid, _kf, PREMIO_FEEDBACK, adesso_it().isoformat()))
            _accredita_stateri(conn, uid, PREMIO_FEEDBACK, "premio")

        for chiave, _ in CRITERI:
            v = request.form.get("crit_" + chiave)
            if v in ("0", "1"):
                esegui(conn, "INSERT INTO valutazioni_criteri (tavolo_id, utente_id, criterio, voto) VALUES (?, ?, ?, ?)",
                       (tavolo_id, uid, chiave, int(v)))

        for a in altri:
            presente = request.form.get(f"presente_{a['id']}") == "1"
            esegui(conn, "INSERT INTO presenze (tavolo_id, segnalatore_id, utente_id, presente) VALUES (?, ?, ?, ?)",
                   (tavolo_id, uid, a["id"], 1 if presente else 0))
            if presente:
                p = request.form.get(f"compat_{a['id']}")
                if p in ("1", "2", "3", "4", "5"):
                    esegui(conn, "INSERT INTO compatibilita (tavolo_id, da_utente, a_utente, punteggio) VALUES (?, ?, ?, ?)",
                           (tavolo_id, uid, a["id"], int(p)))

        for a in altri:
            if request.form.get(f"presente_{a['id']}") == "1":
                try:
                    mio_voto = int(request.form.get(f"compat_{a['id']}", "0"))
                except ValueError:
                    mio_voto = 0
                if mio_voto >= 4:
                    suo = esegui(conn, "SELECT punteggio FROM compatibilita WHERE tavolo_id = ? AND da_utente = ? AND a_utente = ?",
                                 (tavolo_id, a["id"], uid)).fetchone()
                    if suo and int(suo["punteggio"]) >= 4:
                        _crea_match(conn, uid, a["id"], tavolo_id)
        conn.commit()
        conn.close()
        flash("Grazie! La tua valutazione è stata registrata.")
        return redirect(url_for("dettaglio_tavolo", tavolo_id=tavolo_id))

    conn.close()
    return render_template("feedback.html", tavolo=tavolo, altri=altri,
                           criteri=CRITERI, prezzi=PREZZI, compat=COMPAT)


@app.route("/tavolo/<int:tavolo_id>/assenza/<int:utente_target>", methods=["POST"])
@login_richiesto
def segna_assenza(tavolo_id, utente_target):
    conn = get_db()
    tavolo = esegui(conn, "SELECT organizzatore_id, data_ora FROM tavoli WHERE id = ?", (tavolo_id,)).fetchone()
    if not tavolo:
        conn.close()
        abort(404)
    if tavolo["organizzatore_id"] != session["utente_id"]:
        conn.close()
        abort(403)
    if not e_concluso(tavolo["data_ora"]):
        conn.close()
        flash("Le assenze si segnano dopo la serata.")
        return redirect(url_for("dettaglio_tavolo", tavolo_id=tavolo_id))
    if utente_target == tavolo["organizzatore_id"] or not e_iscritto(conn, tavolo_id, utente_target):
        conn.close()
        abort(400)

    esistente = esegui(conn, "SELECT id, COALESCE(penale, 0) AS penale FROM assenze WHERE tavolo_id = ? AND utente_id = ?",
                       (tavolo_id, utente_target)).fetchone()
    if esistente:
        esegui(conn, "DELETE FROM assenze WHERE id = ?", (esistente["id"],))
        if int(esistente["penale"]) > 0:
            _rimborsa_alx(conn, utente_target, esistente["penale"], "assenza rimossa")
        flash("Assenza rimossa.")
    else:
        tolti = _penale(conn, utente_target, 40)
        esegui(conn, "INSERT INTO assenze (tavolo_id, utente_id, creato_il, penale) VALUES (?, ?, ?, ?)",
               (tavolo_id, utente_target, datetime.now().isoformat(), tolti))
        esegui(conn, "UPDATE utenti SET streak_bonus = 0 WHERE id = ?", (utente_target,))
        if tolti:
            notifica(conn, utente_target, "wallet", "Assenza segnata",
                     "Ti è stata segnata un'assenza: %d stateri tolti." % tolti, url_for("wallet"))
        flash("Assenza segnata.")
    conn.commit()
    conn.close()
    return redirect(url_for("dettaglio_tavolo", tavolo_id=tavolo_id))


def leggi_messaggi(conn, tavolo_id, dopo):
    if dopo <= 0:
        righe = esegui(conn, """
            SELECT m.id, m.testo, m.creato_il, m.utente_id, u.nome, u.foto_url
            FROM messaggi m JOIN utenti u ON u.id = m.utente_id
            WHERE m.tavolo_id = ?
            ORDER BY m.id DESC LIMIT 100
        """, (tavolo_id,)).fetchall()
        righe = list(reversed(righe))
    else:
        righe = esegui(conn, """
            SELECT m.id, m.testo, m.creato_il, m.utente_id, u.nome, u.foto_url
            FROM messaggi m JOIN utenti u ON u.id = m.utente_id
            WHERE m.tavolo_id = ? AND m.id > ?
            ORDER BY m.id ASC LIMIT 200
        """, (tavolo_id, dopo)).fetchall()

    uid = session.get("utente_id")
    risultato = []
    for r in righe:
        try:
            ora = datetime.fromisoformat(r["creato_il"]).strftime("%d/%m %H:%M")
        except (ValueError, TypeError):
            ora = ""
        risultato.append({
            "id": r["id"],
            "testo": r["testo"],
            "ora": ora,
            "nome": r["nome"],
            "foto_url": r["foto_url"],
            "utente_id": r["utente_id"],
            "mio": r["utente_id"] == uid,
        })
    return risultato


@app.route("/tavolo/<int:tavolo_id>/chat")
@login_richiesto
def chat_tavolo(tavolo_id):
    conn = get_db()
    tavolo = esegui(conn, "SELECT id, tema FROM tavoli WHERE id = ?", (tavolo_id,)).fetchone()
    if not tavolo:
        conn.close()
        abort(404)
    if not e_iscritto(conn, tavolo_id, session["utente_id"]):
        conn.close()
        flash("La chat è riservata ai partecipanti del banchetto.")
        return redirect(url_for("dettaglio_tavolo", tavolo_id=tavolo_id))
    conn.close()
    return render_template("chat.html", tavolo=tavolo)


@app.route("/tavolo/<int:tavolo_id>/chat/messaggi")
@login_richiesto
def chat_messaggi(tavolo_id):
    try:
        dopo = int(request.args.get("dopo", 0))
    except ValueError:
        dopo = 0
    conn = get_db()
    if not e_iscritto(conn, tavolo_id, session["utente_id"]):
        conn.close()
        abort(403)
    messaggi = leggi_messaggi(conn, tavolo_id, dopo)
    conn.close()
    return jsonify(messaggi)


def _premio_chat(conn, uid, tavolo_id, testo):
    if len(testo) < 5 or _punti_notifiche(conn, uid) <= 0:
        return 0
    altri = esegui(conn, "SELECT COUNT(*) AS n FROM iscrizioni WHERE tavolo_id = ? AND utente_id != ?",
                   (tavolo_id, uid)).fetchone()["n"]
    oggi = adesso_it().date().isoformat()
    fatti = esegui(conn, "SELECT COUNT(*) AS n FROM wallet_alx_mov WHERE utente_id = ? AND tipo = 'chat' AND creato_il >= ?",
                   (uid, oggi)).fetchone()["n"]
    if int(altri) == 0 or int(fatti) >= 3:
        return 0
    _accredita_stateri(conn, uid, 1, "chat")
    return 1


def _avvisa_chat_tavolo(conn, tavolo_id, autore):
    t = esegui(conn, "SELECT tema FROM tavoli WHERE id = ?", (tavolo_id,)).fetchone()
    nome = esegui(conn, "SELECT nome FROM utenti WHERE id = ?", (autore,)).fetchone()
    link = url_for("chat_tavolo", tavolo_id=tavolo_id)
    for r in esegui(conn, "SELECT utente_id FROM iscrizioni WHERE tavolo_id = ? AND utente_id != ?",
                    (tavolo_id, autore)).fetchall():
        if esegui(conn, "SELECT 1 AS ok FROM notifiche WHERE utente_id = ? AND tipo = 'chat_tavolo' AND link = ? AND letta = 0",
                  (r["utente_id"], link)).fetchone():
            continue
        notifica(conn, r["utente_id"], "chat_tavolo", (t["tema"] if t else "Banchetto"),
                 ((nome["nome"] if nome else "Un commensale") + " ha scritto nella chat del banchetto"),
                 link, autore)


@app.route("/tavolo/<int:tavolo_id>/chat/invia", methods=["POST"])
@login_richiesto
def chat_invia(tavolo_id):
    testo = request.form.get("testo", "").strip()[:1000]
    conn = get_db()
    if not e_iscritto(conn, tavolo_id, session["utente_id"]):
        conn.close()
        abort(403)
    if testo:
        esegui(conn,
               "INSERT INTO messaggi (tavolo_id, utente_id, testo, creato_il) VALUES (?, ?, ?, ?)",
               (tavolo_id, session["utente_id"], testo, datetime.now().isoformat()))
        _avvisa_chat_tavolo(conn, tavolo_id, session["utente_id"])
        _premio_chat(conn, session["utente_id"], tavolo_id, testo)
        conn.commit()
    conn.close()
    if request.headers.get("X-Requested-With") == "fetch":
        return jsonify({"ok": True})
    return redirect(url_for("chat_tavolo", tavolo_id=tavolo_id))


_ALF_COD = "23456789ABCDEFGHJKLMNPQRSTUVWXYZ"


def _codice_invito(uid):
    import hashlib
    n, s = int(uid), ""
    for _ in range(4):
        s = _ALF_COD[n % 32] + s
        n //= 32
    h = hashlib.sha256((str(app.secret_key) + ":inv:" + str(uid)).encode()).digest()
    return s + "".join(_ALF_COD[b % 32] for b in h[:4])


def _uid_da_codice(cod):
    cod = (cod or "").upper().replace(" ", "").replace("-", "")
    if len(cod) != 8 or any(c not in _ALF_COD for c in cod):
        return None
    n = 0
    for c in cod[:4]:
        n = n * 32 + _ALF_COD.index(c)
    return n if n and _codice_invito(n) == cod else None


@app.route("/registrati", methods=["GET", "POST"])
def registrati():
    _inv = request.args.get("invito", "")
    if _inv.isdigit():
        session["invito_da"] = int(_inv)
    if request.method == "POST":
        _cod = request.form.get("codice_invito", "").strip()
        if _cod:
            _cu = _uid_da_codice(_cod)
            if not _cu:
                flash("Il codice invito non è valido: controllalo oppure lascia il campo vuoto.")
                return render_template("registrati.html")
            session["invito_da"] = _cu
        nome = request.form["nome"].strip()
        email = request.form["email"].strip().lower()
        password = request.form["password"]
        data_nascita = request.form.get("data_nascita", "").strip()
        citta = request.form.get("citta", "").strip()
        interessi = request.form.get("interessi", "").strip()

        if len(password) < 6:
            flash("La password deve avere almeno 6 caratteri.")
            return render_template("registrati.html")
        if request.form.get("accetto") != "1":
            flash("Per registrarti devi accettare Privacy, Termini e regole del Portafoglio Stateri.")
            return render_template("registrati.html")

        eta = eta_da(data_nascita)
        if eta is None or eta < 18:
            flash("Devi essere maggiorenne e indicare una data di nascita valida.")
            return render_template("registrati.html")

        conn = get_db()
        try:
            nuovo_id = inserisci(
                conn,
                "INSERT INTO utenti (nome, email, password_hash, interessi, creato_il, data_nascita, citta, email_verificata) VALUES (?, ?, ?, ?, ?, ?, ?, 0)",
                (nome, email, generate_password_hash(password), interessi, datetime.now().isoformat(), data_nascita, citta)
            )
            conn.commit()
            session["utente_id"] = nuovo_id
            session["utente_nome"] = nome
            esegui(conn, "UPDATE utenti SET termini_il = ? WHERE id = ?", (adesso_it().isoformat(), nuovo_id))
            _ref = session.pop("invito_da", None)
            if _ref and _ref != nuovo_id and utente_per_id(conn, _ref):
                esegui(conn, "UPDATE utenti SET invitato_da = ? WHERE id = ?", (_ref, nuovo_id))
            conn.commit()
            try:
                _invia_verifica(conn, nuovo_id, nome, email)
            except Exception:
                pass
            conn.close()
            flash("Benvenuto! Ti abbiamo inviato un'email: conferma l'indirizzo per creare banchetti e invitare gli amici.")
            return redirect(url_for("home"))
        except IntegrityError:
            conn.rollback()
            conn.close()
            flash("Esiste già un account con questa email.")
            return render_template("registrati.html")

    return render_template("registrati.html")


@app.route("/accedi", methods=["GET", "POST"])
def accedi():
    if request.method == "POST":
        email = request.form["email"].strip().lower()
        password = request.form["password"]

        conn = get_db()
        _ip = (request.headers.get("X-Forwarded-For", request.remote_addr or "").split(",")[0]).strip()
        _lim = (adesso_it() - timedelta(minutes=15)).isoformat()
        _falliti = int(esegui(conn, "SELECT COUNT(*) AS n FROM login_tentativi WHERE creato_il > ? AND (email = ? OR ip = ?)",
                              (_lim, email, _ip)).fetchone()["n"])
        if _falliti >= 8:
            conn.close()
            flash("Troppi tentativi di accesso: riprova tra 15 minuti.")
            return render_template("accedi.html")
        utente = esegui(conn, "SELECT * FROM utenti WHERE email = ?", (email,)).fetchone()

        if utente and utente["password_hash"] and check_password_hash(utente["password_hash"], password):
            esegui(conn, "DELETE FROM login_tentativi WHERE email = ?", (email,))
            conn.commit()
            conn.close()
            session["utente_id"] = utente["id"]
            session["utente_nome"] = utente["nome"]
            return redirect(url_for("home"))

        esegui(conn, "INSERT INTO login_tentativi (email, ip, creato_il) VALUES (?, ?, ?)", (email, _ip, adesso_it().isoformat()))
        esegui(conn, "DELETE FROM login_tentativi WHERE creato_il < ?", ((adesso_it() - timedelta(days=1)).isoformat(),))
        conn.commit()
        conn.close()
        flash("Email o password non corretti.")

    return render_template("accedi.html")


def _google_attivo():
    return bool(os.environ.get("GOOGLE_OAUTH_CLIENT_ID", "").strip() and os.environ.get("GOOGLE_OAUTH_CLIENT_SECRET", "").strip())


def _google_visibile():
    ua = request.headers.get("User-Agent", "")
    return _google_attivo() and "SymposiumApp" not in ua


app.jinja_env.globals["google_attivo"] = _google_visibile


def _google_redirect():
    uri = url_for("google_ritorno", _external=True)
    if uri.startswith("http://") and "localhost" not in uri and "127.0.0.1" not in uri:
        uri = "https://" + uri[len("http://"):]
    return uri


@app.route("/google/accedi")
def google_accedi():
    if not _google_attivo():
        flash("Accesso con Google non ancora disponibile.")
        return redirect(url_for("accedi"))
    import secrets
    from urllib.parse import urlencode
    stato = secrets.token_urlsafe(24)
    session["google_stato"] = stato
    par = {
        "client_id": os.environ["GOOGLE_OAUTH_CLIENT_ID"].strip(),
        "redirect_uri": _google_redirect(),
        "response_type": "code",
        "scope": "openid email profile",
        "state": stato,
        "prompt": "select_account",
    }
    return redirect("https://accounts.google.com/o/oauth2/v2/auth?" + urlencode(par))


@app.route("/google/ritorno")
def google_ritorno():
    import json
    import urllib.request
    from urllib.parse import urlencode
    if not _google_attivo() or request.args.get("error"):
        flash("Accesso con Google annullato.")
        return redirect(url_for("accedi"))
    atteso = session.pop("google_stato", None)
    if not atteso or request.args.get("state") != atteso or not request.args.get("code"):
        flash("Accesso con Google non riuscito: riprova.")
        return redirect(url_for("accedi"))
    try:
        dati = urlencode({
            "code": request.args["code"],
            "client_id": os.environ["GOOGLE_OAUTH_CLIENT_ID"].strip(),
            "client_secret": os.environ["GOOGLE_OAUTH_CLIENT_SECRET"].strip(),
            "redirect_uri": _google_redirect(),
            "grant_type": "authorization_code",
        }).encode()
        with urllib.request.urlopen(urllib.request.Request("https://oauth2.googleapis.com/token", data=dati), timeout=20) as r:
            tok = json.loads(r.read().decode())
        rq = urllib.request.Request("https://openidconnect.googleapis.com/v1/userinfo",
                                    headers={"Authorization": "Bearer " + tok["access_token"]})
        with urllib.request.urlopen(rq, timeout=20) as r:
            info = json.loads(r.read().decode())
    except Exception:
        flash("Non riesco a contattare Google: riprova tra qualche secondo.")
        return redirect(url_for("accedi"))
    email = (info.get("email") or "").strip().lower()
    if not email or not info.get("email_verified"):
        flash("Google non ha confermato la tua email: usa la registrazione con email.")
        return redirect(url_for("accedi"))
    conn = get_db()
    u = esegui(conn, "SELECT id, nome FROM utenti WHERE email = ?", (email,)).fetchone()
    nuovo = False
    if u:
        uid, nome = u["id"], u["nome"]
        esegui(conn, "UPDATE utenti SET google_id = ?, email_verificata = 1 WHERE id = ?", (info.get("sub"), uid))
    else:
        nome = (info.get("name") or email.split("@")[0]).strip()[:60]
        uid = inserisci(
            conn,
            "INSERT INTO utenti (nome, email, password_hash, interessi, creato_il, data_nascita, citta, email_verificata, termini_il, google_id) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            (nome, email, "", "", datetime.now().isoformat(), "", "", 1, adesso_it().isoformat(), info.get("sub")))
        nuovo = True
        _ref = session.pop("invito_da", None)
        if _ref and _ref != uid and utente_per_id(conn, _ref):
            esegui(conn, "UPDATE utenti SET invitato_da = ? WHERE id = ?", (_ref, uid))
            _premio_invito(conn, uid, _ref)
    conn.commit()
    conn.close()
    session["utente_id"] = uid
    session["utente_nome"] = nome
    if nuovo:
        flash("Benvenuto! Completa il profilo: data di nascita (maggiorenni) e una foto tua.")
        return redirect(url_for("modifica_profilo"))
    return redirect(url_for("home"))


def _facebook_id_app():
    return os.environ.get("FACEBOOK_APP_ID", "1442077694209089").strip()


def _facebook_attivo():
    return bool(_facebook_id_app() and os.environ.get("FACEBOOK_APP_SECRET", "").strip())


app.jinja_env.globals["facebook_attivo"] = _facebook_attivo


def _facebook_redirect():
    uri = url_for("facebook_ritorno", _external=True)
    if uri.startswith("http://") and "localhost" not in uri and "127.0.0.1" not in uri:
        uri = "https://" + uri[len("http://"):]
    return uri


@app.route("/facebook/accedi")
def facebook_accedi():
    if not _facebook_attivo():
        flash("Accesso con Facebook non ancora disponibile.")
        return redirect(url_for("accedi"))
    import secrets
    from urllib.parse import urlencode
    stato = secrets.token_urlsafe(24)
    session["facebook_stato"] = stato
    par = {
        "client_id": _facebook_id_app(),
        "redirect_uri": _facebook_redirect(),
        "state": stato,
        "scope": "public_profile,email",
        "response_type": "code",
    }
    return redirect("https://www.facebook.com/v21.0/dialog/oauth?" + urlencode(par))


@app.route("/facebook/ritorno")
def facebook_ritorno():
    import json
    import urllib.request
    from urllib.parse import urlencode
    if not _facebook_attivo() or request.args.get("error"):
        flash("Accesso con Facebook annullato.")
        return redirect(url_for("accedi"))
    atteso = session.pop("facebook_stato", None)
    if not atteso or request.args.get("state") != atteso or not request.args.get("code"):
        flash("Accesso con Facebook non riuscito: riprova.")
        return redirect(url_for("accedi"))
    try:
        par = urlencode({
            "client_id": _facebook_id_app(),
            "client_secret": os.environ["FACEBOOK_APP_SECRET"].strip(),
            "redirect_uri": _facebook_redirect(),
            "code": request.args["code"],
        })
        with urllib.request.urlopen("https://graph.facebook.com/v21.0/oauth/access_token?" + par, timeout=20) as r:
            tok = json.loads(r.read().decode())
        par2 = urlencode({"fields": "id,name,email", "access_token": tok["access_token"]})
        with urllib.request.urlopen("https://graph.facebook.com/v21.0/me?" + par2, timeout=20) as r:
            info = json.loads(r.read().decode())
    except Exception:
        flash("Non riesco a contattare Facebook: riprova tra qualche secondo.")
        return redirect(url_for("accedi"))
    fb_id = str(info.get("id") or "").strip()
    email = (info.get("email") or "").strip().lower()
    if not fb_id:
        flash("Facebook non ha restituito i dati: riprova.")
        return redirect(url_for("accedi"))
    conn = get_db()
    u = esegui(conn, "SELECT id, nome FROM utenti WHERE facebook_id = ?", (fb_id,)).fetchone()
    if not u and email:
        u = esegui(conn, "SELECT id, nome FROM utenti WHERE email = ?", (email,)).fetchone()
    nuovo = False
    if u:
        uid, nome = u["id"], u["nome"]
        esegui(conn, "UPDATE utenti SET facebook_id = ? WHERE id = ?", (fb_id, uid))
        if email:
            esegui(conn, "UPDATE utenti SET email_verificata = 1 WHERE id = ? AND email = ?", (uid, email))
    else:
        if not email:
            conn.close()
            flash("Facebook non ha condiviso la tua email: usa la registrazione con email oppure con Google.")
            return redirect(url_for("accedi"))
        nome = (info.get("name") or email.split("@")[0]).strip()[:60]
        uid = inserisci(
            conn,
            "INSERT INTO utenti (nome, email, password_hash, interessi, creato_il, data_nascita, citta, email_verificata, termini_il, facebook_id) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            (nome, email, "", "", datetime.now().isoformat(), "", "", 1, adesso_it().isoformat(), fb_id))
        nuovo = True
        _ref = session.pop("invito_da", None)
        if _ref and _ref != uid and utente_per_id(conn, _ref):
            esegui(conn, "UPDATE utenti SET invitato_da = ? WHERE id = ?", (_ref, uid))
            _premio_invito(conn, uid, _ref)
    conn.commit()
    conn.close()
    session["utente_id"] = uid
    session["utente_nome"] = nome
    if nuovo:
        flash("Benvenuto! Completa il profilo: data di nascita (maggiorenni) e una foto tua.")
        return redirect(url_for("modifica_profilo"))
    return redirect(url_for("home"))


@app.route("/facebook/eliminazione", methods=["POST"])
def facebook_eliminazione():
    import base64
    import hashlib
    import hmac
    import json
    import secrets
    segreto = os.environ.get("FACEBOOK_APP_SECRET", "").strip()
    try:
        firma, payload = request.form.get("signed_request", "").split(".", 1)

        def _b64(x):
            return base64.urlsafe_b64decode(x + "=" * (-len(x) % 4))

        atteso = hmac.new(segreto.encode(), payload.encode(), hashlib.sha256).digest()
        if not segreto or not hmac.compare_digest(_b64(firma), atteso):
            return jsonify({"errore": "firma non valida"}), 400
        fb_id = str(json.loads(_b64(payload)).get("user_id") or "").strip()
    except Exception:
        return jsonify({"errore": "richiesta non valida"}), 400
    if not fb_id:
        return jsonify({"errore": "utente mancante"}), 400
    conn = get_db()
    u = esegui(conn, "SELECT id, password_hash, google_id FROM utenti WHERE facebook_id = ?", (fb_id,)).fetchone()
    if u:
        if (u["password_hash"] or "").strip() or (u["google_id"] or "").strip():
            esegui(conn, "UPDATE utenti SET facebook_id = NULL WHERE id = ?", (u["id"],))
        else:
            cancella_utente(conn, u["id"])
        conn.commit()
    conn.close()
    codice = secrets.token_hex(8)
    stato = url_for("eliminazione_dati", _external=True)
    if stato.startswith("http://") and "localhost" not in stato and "127.0.0.1" not in stato:
        stato = "https://" + stato[len("http://"):]
    return jsonify({"url": stato + "?codice=" + codice, "confirmation_code": codice})


@app.route("/esci")
def esci():
    session.clear()
    return redirect(url_for("home"))


@app.route("/utente/<int:utente_id>")
def profilo_utente(utente_id):
    conn = get_db()
    u = utente_per_id(conn, utente_id)
    if not u:
        conn.close()
        abort(404)

    organizzati = esegui(conn, "SELECT COUNT(*) AS n FROM tavoli WHERE organizzatore_id = ?", (utente_id,)).fetchone()["n"]
    partecipato = esegui(conn, """
        SELECT COUNT(*) AS n FROM iscrizioni i
        JOIN tavoli t ON t.id = i.tavolo_id
        WHERE i.utente_id = ? AND t.organizzatore_id != ?
    """, (utente_id, utente_id)).fetchone()["n"]
    assenze = esegui(conn, "SELECT COUNT(*) AS n FROM assenze WHERE utente_id = ?", (utente_id,)).fetchone()["n"]

    rc = esegui(conn, "SELECT COUNT(*) AS n, AVG(punteggio) AS media FROM compatibilita WHERE a_utente = ?", (utente_id,)).fetchone()
    compat_label = None
    if rc and int(rc["n"]) >= 3 and rc["media"] is not None:
        compat_label = etichetta_compat(float(rc["media"]))

    io = utente_per_id(conn, session.get("utente_id"))
    conn.close()

    suoi = [x.strip() for x in (u["interessi"] or "").split(",") if x.strip()]
    miei = set_interessi(io["interessi"]) if io else set()
    interessi = [{"nome": x, "comune": x.lower() in miei} for x in suoi]
    interessi.sort(key=lambda i: not i["comune"])

    return render_template(
        "utente.html",
        u=u,
        interessi=interessi,
        n_comune=sum(1 for i in interessi if i["comune"]),
        organizzati=organizzati,
        partecipato=partecipato,
        assenze=assenze,
        affidabilita=affidabilita(assenze, partecipato),
        affidabilita_pct=(max(0, round(100 * (partecipato - assenze) / partecipato)) if partecipato else None),
        compat_label=compat_label,
        mio=(session.get("utente_id") == utente_id),
        **stato_relazione(utente_id),
        **{k: v for k, v in info_badge(utente_id).items() if k != "assenze"},
        **stato_match(utente_id),
    )


@app.route("/profilo/modifica", methods=["GET", "POST"])
@login_richiesto
def modifica_profilo():
    conn = get_db()
    uid = session["utente_id"]

    if request.method == "POST":
        nome = request.form["nome"].strip()
        _v = esegui(conn, "SELECT profilo_verificato, data_nascita FROM utenti WHERE id = ?", (uid,)).fetchone()
        if _v and _v["profilo_verificato"] and int(_v["profilo_verificato"]) == 1:
            data_nascita = _v["data_nascita"]
        else:
            data_nascita = request.form.get("data_nascita", "").strip()
        eta = eta_da(data_nascita)
        if eta is None or eta < 18:
            conn.close()
            flash("Data di nascita non valida: serve la maggiore età.")
            return redirect(url_for("modifica_profilo"))

        esegui(conn, """
            UPDATE utenti SET nome = ?, data_nascita = ?, citta = ?, professione = ?,
                              formazione = ?, bio = ?, interessi = ?
            WHERE id = ?
        """, (nome, data_nascita, request.form.get("citta", "").strip(),
              request.form.get("professione", "").strip(), request.form.get("formazione", "").strip(),
              request.form.get("bio", "").strip(), request.form.get("interessi", "").strip(), uid))

        genere = request.form.get("genere", "")
        if genere not in ("", "donna", "uomo", "altro"):
            genere = ""
        lingue = ", ".join(x for x in request.form.getlist("lingue") if x in LINGUE)
        esegui(conn, "UPDATE utenti SET genere = ?, lingue = ? WHERE id = ?", (genere, lingue, uid))
        _ig = request.form.get("instagram", "").strip().lstrip("@")
        if not re.fullmatch(r"[A-Za-z0-9._]{1,30}", _ig or ""):
            _ig = ""
        _arc = ",".join([x for x in request.form.getlist("archetipo") if x in dict(ARCHETIPI)][:2])
        esegui(conn, "UPDATE utenti SET instagram = ?, archetipo = ?, mostra_segno = ?, mostra_nascita = ? WHERE id = ?",
               (_ig, _arc, 1 if request.form.get("mostra_segno") == "1" else 0,
                1 if request.form.get("mostra_nascita") == "1" else 0, uid))

        nuova_foto = salva_foto(request.files.get("foto"), "profili")
        if nuova_foto:
            esegui(conn, "UPDATE utenti SET foto_url = ? WHERE id = ?", (nuova_foto, uid))

        conn.commit()
        conn.close()
        session["utente_nome"] = nome
        flash("Profilo aggiornato.")
        return redirect(url_for("profilo_utente", utente_id=uid))

    u = utente_per_id(conn, uid)
    conn.close()
    return render_template("modifica_profilo.html", u=u)


NOMI_CASA = [
    "Focolare di Estia", "Mensa di Demetra", "Tavola di Dioniso", "Giardino delle Esperidi",
    "Dimora di Filemone e Bauci", "Sala di Ebe", "Reggia di Alcinoo", "Isola di Calipso",
    "Frutteto di Pomona", "Villa di Flora", "Oasi di Ambrosia",
    "Dimora di Calliope", "Dimora di Clio", "Dimora di Erato", "Dimora di Euterpe",
    "Dimora di Melpomene", "Dimora di Polimnia", "Dimora di Tersicore", "Dimora di Talia",
    "Dimora di Urania",
]
app.jinja_env.globals["NOMI_CASA"] = NOMI_CASA

MOOD_BANCHETTI = [
    ("party", "🎉 Party lover"), ("relax", "😌 Relax"), ("avventuroso", "🧗 Avventuroso"),
    ("ricercato", "🥂 Ricercato"), ("easy", "😎 Easy"), ("intimo", "🕯️ Intimo"),
]
MOOD_PER_CHIAVE = dict(MOOD_BANCHETTI)
FASCE_ETA_BANCHETTI = [("u30", "Under 30", 18, 29), ("30-49", "30-49", 30, 49),
                       ("50", "50+", 50, 120), ("tutte", "Per tutte le età", None, None)]
app.jinja_env.globals["MOOD_BANCHETTI"] = MOOD_BANCHETTI
app.jinja_env.globals["MOOD_PER_CHIAVE"] = MOOD_PER_CHIAVE
app.jinja_env.globals["FASCE_ETA_BANCHETTI"] = FASCE_ETA_BANCHETTI


@app.route("/tavolo/nuovo", methods=["GET", "POST"])
@login_richiesto
def nuovo_tavolo():
    from datetime import timedelta as _td
    _c = get_db()
    _n_assenze = int(esegui(_c, "SELECT COUNT(*) AS n FROM assenze WHERE utente_id = ? AND creato_il > ?",
                            (session["utente_id"], (adesso_it().replace(tzinfo=None) - _td(days=60)).isoformat())).fetchone()["n"])
    _c.close()
    if _n_assenze >= 3:
        flash("Hai saltato troppi banchetti negli ultimi 60 giorni: per ora non puoi crearne di nuovi. Il blocco si scioglie da solo.")
        return redirect(url_for("home"))
    if _n_assenze == 2 and request.method == "GET":
        flash("Attenzione: hai già saltato 2 banchetti negli ultimi 60 giorni. Al terzo non potrai crearne di nuovi.")
    if request.method == "POST":
        tema = request.form.get("tema", "").strip()
        a_casa = request.form.get("modo") == "casa"
        indirizzo_casa = request.form.get("indirizzo_casa", "").strip()[:160]
        if a_casa:
            nome_casa = request.form.get("nome_casa", "")
            if nome_casa not in NOMI_CASA or not indirizzo_casa:
                flash("Per una cena a casa scegli il nome mitologico e scrivi l'indirizzo.")
                return render_template("nuovo_tavolo.html")
            locale_nome = nome_casa + " · casa di " + (session.get("utente_nome") or "un ospite")
        else:
            locale_nome = request.form["locale"]
        citta = request.form.get("citta", "").strip()
        data_ora = request.form["data_ora"]
        obiettivo = request.form.get("obiettivo", "")
        descrizione = request.form.get("descrizione", "").strip()
        posti = int(request.form.get("posti_totali", 6))
        minimo = int(request.form.get("min_partecipanti", 4))
        eta_min = int(request.form.get("eta_min", 18))
        eta_max = int(request.form.get("eta_max", 65))
        tipologia = request.form.get("tipologia", "")
        if tipologia not in TIPOLOGIE_PER_SLUG:
            flash("Scegli la tipologia del banchetto.")
            return render_template("nuovo_tavolo.html")
        esclusivo_sel = request.form.get("esclusivo") == "1" or TIPOLOGIE_PER_SLUG[tipologia]["esclusiva"]
        if not tema:
            tema = TIPOLOGIE_PER_SLUG[tipologia]["nome"] + " - " + locale_nome
        minimo = max(2, min(minimo, posti))

        if eta_min > eta_max:
            flash("La fascia d'età non è valida.")
            return render_template("nuovo_tavolo.html")

        _r = request.form.get("raggio_km", "")
        raggio_km = int(_r) if _r in ("10", "30", "50", "100") else None
        try:
            spesa = int(request.form.get("spesa_indicativa", "").strip())
        except ValueError:
            spesa = None
        if spesa is not None and not 1 <= spesa <= 500:
            spesa = None
        try:
            lat = float(request.form.get("lat", ""))
            lng = float(request.form.get("lng", ""))
        except ValueError:
            lat, lng = None, None
        if a_casa:
            lat, lng = None, None
        dati = {
            "tema": tema, "locale": locale_nome, "citta": citta, "data_ora": data_ora,
            "obiettivo": obiettivo, "descrizione": descrizione, "posti": posti, "minimo": minimo,
            "eta_min": eta_min, "eta_max": eta_max, "tipologia": tipologia,
            "esclusivo_sel": esclusivo_sel, "raggio_km": raggio_km,
            "gusto_limite": 1 if request.form.get("gusto_limite") == "1" else 0,
            "spesa": spesa, "dopo": request.form.get("dopo_cena", "").strip()[:120],
            "cerchio_id": request.form.get("cerchio_id", ""),
            "su_richiesta": request.form.get("su_richiesta") == "1",
            "mood": request.form.get("mood") if request.form.get("mood") in MOOD_PER_CHIAVE else "",
            "lat": lat, "lng": lng, "a_casa": a_casa, "indirizzo_casa": indirizzo_casa,
        }
        utente_id = session["utente_id"]
        conn = get_db()
        tavolo_id, errore = crea_banchetto(conn, utente_id, session.get("utente_nome"), dati)
        if errore:
            conn.close()
            flash(errore)
            return render_template("nuovo_tavolo.html")
        conn.commit()
        conn.close()
        return redirect(url_for("dettaglio_tavolo", tavolo_id=tavolo_id, preset=1))

    return render_template("nuovo_tavolo.html", scelta=not request.args)


def crea_banchetto(conn, utente_id, nome_utente, dati):
    locale_nome = dati["locale"]
    citta = dati["citta"]
    tipologia = dati["tipologia"]
    tema = dati["tema"]
    posti = dati["posti"]
    esclusivo_sel = dati["esclusivo_sel"]
    row = esegui(conn, "SELECT id FROM locali WHERE nome = ?", (locale_nome,)).fetchone()
    if row:
        locale_id = row["id"]
    else:
        locale_id = inserisci(conn, "INSERT INTO locali (nome, indirizzo) VALUES (?, ?)", (locale_nome, ""))

    _alx_pagati = 0
    if esclusivo_sel and pagamento_attivo(conn) and not e_admin(conn, utente_id):
        if not e_premium(conn, utente_id):
            return None, "I banchetti degli dei sono riservati agli utenti Premium: attiva il Premium dalla pagina Premium."
        costo_dei = prezzo_alx(conn, "prezzo_banchetto_dei", 200)
        if costo_dei > 0:
            ok_spesa, msg_spesa = spendi_alx(conn, utente_id, costo_dei, "banchetto_dei")
            if not ok_spesa:
                return None, msg_spesa
            _alx_pagati = int(costo_dei)
    tavolo_id = inserisci(conn, """
        INSERT INTO tavoli (tema, locale_id, organizzatore_id, data_ora, obiettivo, posti_totali,
                            creato_il, citta, descrizione, min_partecipanti, eta_min, eta_max, foto_url)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
    """, (tema, locale_id, utente_id, dati["data_ora"], dati["obiettivo"], posti,
          datetime.now().isoformat(), citta, dati["descrizione"], dati["minimo"],
          dati["eta_min"], dati["eta_max"], None))
    esegui(conn,
           "INSERT INTO iscrizioni (tavolo_id, utente_id, iscritto_il) VALUES (?, ?, ?)",
           (tavolo_id, utente_id, datetime.now().isoformat()))
    esegui(conn, "UPDATE tavoli SET tipologia = ? WHERE id = ?", (tipologia, tavolo_id))
    if _alx_pagati:
        esegui(conn, "UPDATE tavoli SET alx_pagati = ? WHERE id = ?", (_alx_pagati, tavolo_id))
    esegui(conn, "UPDATE tavoli SET raggio_km = ?, gusto_limite = ? WHERE id = ?",
           (dati["raggio_km"], dati["gusto_limite"], tavolo_id))
    if dati["spesa"] is not None:
        esegui(conn, "UPDATE tavoli SET spesa_indicativa = ? WHERE id = ?", (dati["spesa"], tavolo_id))
    if dati["dopo"]:
        esegui(conn, "UPDATE tavoli SET dopo_cena = ? WHERE id = ?", (dati["dopo"], tavolo_id))
    if str(dati.get("cerchio_id", "")).isdigit():
        _crea_posti_cerchio(conn, int(dati["cerchio_id"]), tavolo_id, utente_id, tema, posti)
    if dati["su_richiesta"]:
        esegui(conn, "UPDATE tavoli SET su_richiesta = 1 WHERE id = ?", (tavolo_id,))
    if dati.get("mood"):
        esegui(conn, "UPDATE tavoli SET mood = ? WHERE id = ?", (dati["mood"], tavolo_id))
    if esclusivo_sel and e_premium(conn, utente_id):
        esegui(conn, "UPDATE tavoli SET esclusivo = 1 WHERE id = ?", (tavolo_id,))
    if dati.get("a_casa"):
        esegui(conn, "UPDATE tavoli SET a_casa = 1, indirizzo_casa = ? WHERE id = ?",
               (dati.get("indirizzo_casa", ""), tavolo_id))
        lat, lng = geocodifica(citta, citta)
    else:
        lat, lng = dati.get("lat"), dati.get("lng")
        if lat is None or lng is None:
            lat, lng = geocodifica(locale_nome, citta)
    if lat is not None:
        esegui(conn, "UPDATE tavoli SET lat = ?, lng = ? WHERE id = ?", (lat, lng, tavolo_id))
    destinatari = []
    if citta:
        destinatari = esegui(conn, """
            SELECT id FROM utenti
            WHERE id != ? AND LOWER(COALESCE(citta, '')) = LOWER(?) AND COALESCE(notif_tavoli, 1) = 1
        """, (utente_id, citta)).fetchall()
        for d in destinatari:
            notifica(conn, d["id"], "nuovo_tavolo", locale_nome,
                     f"{nome_utente} ha creato un banchetto che potrebbe interessarti",
                     url_for("dettaglio_tavolo", tavolo_id=tavolo_id), utente_id)
    avvisati = {d["id"] for d in destinatari}
    seguaci = esegui(conn, "SELECT utente_id FROM locali_seguiti WHERE locale_id = ? AND utente_id != ?",
                     (locale_id, utente_id)).fetchall()
    for f in seguaci:
        if f["utente_id"] not in avvisati:
            notifica(conn, f["utente_id"], "locale_seguito", locale_nome,
                     "È stato creato un banchetto in un locale che segui",
                     url_for("dettaglio_tavolo", tavolo_id=tavolo_id), utente_id)
    bloccati_host = relazioni_bloccate(conn, utente_id)
    for f in esegui(conn, "SELECT utente_id FROM host_seguiti WHERE host_id = ?", (utente_id,)).fetchall():
        if f["utente_id"] not in avvisati and f["utente_id"] not in bloccati_host:
            avvisati.add(f["utente_id"])
            notifica(conn, f["utente_id"], "host_seguito", nome_utente,
                     "Un host che segui ha pubblicato un nuovo banchetto",
                     url_for("dettaglio_tavolo", tavolo_id=tavolo_id), utente_id)
    for f in esegui(conn, "SELECT utente_id FROM amici WHERE amico_id = ?", (utente_id,)).fetchall():
        if f["utente_id"] not in avvisati:
            notifica(conn, f["utente_id"], "amico_tavolo", locale_nome,
                     f"Il tuo amico {nome_utente} ha creato un banchetto",
                     url_for("dettaglio_tavolo", tavolo_id=tavolo_id), utente_id)
    return tavolo_id, None


COLONNE_MODELLO = ("tipologia", "tema", "locale", "citta", "lat", "lng", "posti", "minimo", "eta_min",
                   "eta_max", "obiettivo", "descrizione", "spesa", "dopo_cena", "raggio_km",
                   "gusto_limite", "su_richiesta")


GIORNI_IT = ["lunedì", "martedì", "mercoledì", "giovedì", "venerdì", "sabato", "domenica"]


def salva_modello(conn, utente_id, dati, ripeti, cosa="tipo", giorno=None, ora=None):
    """cosa: tipo, giorno oppure entrambi."""
    if cosa == "giorno":
        esiste = esegui(conn, """
            SELECT id FROM modelli_tavolo
            WHERE utente_id = ? AND cosa = 'giorno' AND giorno_sett = ? AND ora = ?
        """, (utente_id, giorno, ora)).fetchone()
        if not esiste:
            inserisci(conn, """
                INSERT INTO modelli_tavolo (utente_id, nome, cosa, giorno_sett, ora, ripeti_giorni, creato_il)
                VALUES (?, ?, 'giorno', ?, ?, 0, ?)
            """, (utente_id, "Ogni " + GIORNI_IT[giorno] + " alle " + ora, giorno, ora,
                  datetime.now().isoformat()))
        return None
    t = TIPOLOGIE_PER_SLUG[dati["tipologia"]]
    giorni = int(ripeti) if (ripeti in ("7", "14", "28") and cosa == "entrambi") else 0
    avviso = None
    if giorni and t["esclusiva"]:
        giorni = 0
        avviso = "I banchetti degli dei non si ripetono in automatico: salvato senza ripetizione."
    if cosa != "entrambi":
        giorno, ora = None, None
    prossima = None
    if giorni:
        prossima = (datetime.fromisoformat(dati["data_ora"]) + timedelta(days=giorni)).isoformat(timespec="minutes")
    valori = {
        "tipologia": dati["tipologia"], "tema": dati["tema"], "locale": dati["locale"],
        "citta": dati["citta"], "lat": dati.get("lat"), "lng": dati.get("lng"),
        "posti": dati["posti"], "minimo": dati["minimo"], "eta_min": dati["eta_min"],
        "eta_max": dati["eta_max"], "obiettivo": dati["obiettivo"], "descrizione": dati["descrizione"],
        "spesa": dati["spesa"], "dopo_cena": dati["dopo"], "raggio_km": dati["raggio_km"],
        "gusto_limite": dati["gusto_limite"], "su_richiesta": 1 if dati["su_richiesta"] else 0,
    }
    esiste = esegui(conn, """
        SELECT id FROM modelli_tavolo
        WHERE utente_id = ? AND tipologia = ? AND locale = ? AND COALESCE(citta, '') = ?
    """, (utente_id, dati["tipologia"], dati["locale"], dati["citta"])).fetchone()
    if esiste:
        imposta = ", ".join(c + " = ?" for c in COLONNE_MODELLO)
        esegui(conn, "UPDATE modelli_tavolo SET " + imposta +
               ", ripeti_giorni = ?, prossima_data = ?, cosa = ?, giorno_sett = ?, ora = ? WHERE id = ?",
               tuple(valori[c] for c in COLONNE_MODELLO) + (giorni, prossima, cosa, giorno, ora, esiste["id"]))
    else:
        nome = (t["nome"] + " - " + dati["locale"])[:80]
        colonne = ", ".join(COLONNE_MODELLO)
        segnaposto = ", ".join("?" for _ in COLONNE_MODELLO)
        inserisci(conn, "INSERT INTO modelli_tavolo (utente_id, nome, " + colonne +
                  ", ripeti_giorni, prossima_data, creato_il, cosa, giorno_sett, ora) VALUES (?, ?, " +
                  segnaposto + ", ?, ?, ?, ?, ?, ?)",
                  (utente_id, nome) + tuple(valori[c] for c in COLONNE_MODELLO) +
                  (giorni, prossima, datetime.now().isoformat(), cosa, giorno, ora))
    return avviso


def prossimo_giorno(giorno, ora):
    """Prossima data futura con quel giorno della settimana e quell'ora (per datetime-local)."""
    adesso = adesso_it().replace(tzinfo=None)
    try:
        h, m = [int(x) for x in ora.split(":")]
    except (ValueError, AttributeError):
        h, m = 20, 0
    d = adesso.replace(hour=h, minute=m, second=0, microsecond=0)
    d += timedelta(days=(giorno - d.weekday()) % 7)
    if d <= adesso:
        d += timedelta(days=7)
    return d.isoformat(timespec="minutes")


def dati_da_tavolo(conn, t):
    l = esegui(conn, "SELECT nome FROM locali WHERE id = ?", (t["locale_id"],)).fetchone()
    tip = TIPOLOGIE_PER_SLUG.get(t["tipologia"] or "")
    return {
        "tema": t["tema"] or "", "locale": l["nome"] if l else "", "citta": t["citta"] or "",
        "data_ora": t["data_ora"], "obiettivo": t["obiettivo"] or "", "descrizione": t["descrizione"] or "",
        "posti": int(t["posti_totali"] or 8), "minimo": int(t["min_partecipanti"] or 4),
        "eta_min": int(t["eta_min"] or 18), "eta_max": int(t["eta_max"] or 65),
        "tipologia": t["tipologia"], "esclusivo_sel": bool(tip and tip["esclusiva"]),
        "raggio_km": t["raggio_km"], "gusto_limite": int(t["gusto_limite"] or 0),
        "spesa": t["spesa_indicativa"], "dopo": t["dopo_cena"] or "", "cerchio_id": "",
        "su_richiesta": bool(t["su_richiesta"]), "lat": t["lat"], "lng": t["lng"],
    }


@app.route("/tavolo/<int:tavolo_id>/preset", methods=["POST"])
@login_richiesto
def tavolo_preset(tavolo_id):
    conn = get_db()
    t = esegui(conn, "SELECT * FROM tavoli WHERE id = ? AND organizzatore_id = ?",
               (tavolo_id, session["utente_id"])).fetchone()
    if not t or t["tipologia"] not in TIPOLOGIE_PER_SLUG:
        conn.close()
        abort(404)
    if t["a_casa"]:
        conn.close()
        flash("Le cene a casa non si possono salvare tra i preimpostati.")
        return redirect(url_for("dettaglio_tavolo", tavolo_id=tavolo_id))
    cosa = request.form.get("cosa", "tipo")
    if cosa not in ("tipo", "giorno", "entrambi"):
        cosa = "tipo"
    quando = datetime.fromisoformat(t["data_ora"])
    avviso = salva_modello(conn, session["utente_id"], dati_da_tavolo(conn, t),
                           request.form.get("ripeti", ""), cosa, quando.weekday(), quando.strftime("%H:%M"))
    conn.commit()
    conn.close()
    flash(avviso or "Salvato tra i preimpostati ✓")
    return redirect(url_for("dettaglio_tavolo", tavolo_id=tavolo_id))


@app.route("/tavolo/<int:tavolo_id>/dettagli", methods=["GET", "POST"])
@login_richiesto
def tavolo_dettagli(tavolo_id):
    conn = get_db()
    t = esegui(conn, "SELECT * FROM tavoli WHERE id = ? AND organizzatore_id = ?",
               (tavolo_id, session["utente_id"])).fetchone()
    if not t:
        conn.close()
        abort(404)
    if request.method == "POST":
        def numero(chiave, minimo, massimo, difetto):
            try:
                v = int(request.form.get(chiave, "").strip())
            except ValueError:
                return difetto
            return v if minimo <= v <= massimo else difetto
        posti = int(t["posti_totali"] or 8)
        tema = request.form.get("tema", "").strip()[:120] or t["tema"]
        eta_min = numero("eta_min", 18, 99, 18)
        eta_max = numero("eta_max", 18, 99, 65)
        if eta_min > eta_max:
            conn.close()
            flash("La fascia d'età non è valida.")
            return redirect(url_for("tavolo_dettagli", tavolo_id=tavolo_id))
        minimo = max(2, min(numero("min_partecipanti", 2, 20, 4), posti))
        r = request.form.get("raggio_km", "")
        esegui(conn, """
            UPDATE tavoli SET tema = ?, descrizione = ?, obiettivo = ?, min_partecipanti = ?,
                eta_min = ?, eta_max = ?, spesa_indicativa = ?, dopo_cena = ?, su_richiesta = ?,
                raggio_km = ?, gusto_limite = ?
            WHERE id = ?
        """, (tema, request.form.get("descrizione", "").strip(), request.form.get("obiettivo", "").strip(),
              minimo, eta_min, eta_max, numero("spesa_indicativa", 1, 500, None),
              request.form.get("dopo_cena", "").strip()[:120],
              1 if request.form.get("su_richiesta") == "1" else 0,
              int(r) if r in ("10", "30", "50", "100") else None,
              1 if request.form.get("gusto_limite") == "1" else 0, tavolo_id))
        _fo = request.files.get("foto")
        if _fo and _fo.filename:
            _uf = salva_foto(_fo, "tavoli")
            if _uf:
                esegui(conn, "UPDATE tavoli SET foto_url = ? WHERE id = ?", (_uf, tavolo_id))
        elif request.form.get("togli_foto") == "1":
            esegui(conn, "UPDATE tavoli SET foto_url = NULL WHERE id = ?", (tavolo_id,))
        conn.commit()
        conn.close()
        flash("Dettagli aggiornati ✓")
        return redirect(url_for("dettaglio_tavolo", tavolo_id=tavolo_id))
    conn.close()
    return render_template("dettagli_tavolo.html", t=t)


def blocco_creazione(conn, uid):
    n = int(esegui(conn, "SELECT COUNT(*) AS n FROM assenze WHERE utente_id = ? AND creato_il > ?",
                   (uid, (adesso_it().replace(tzinfo=None) - timedelta(days=60)).isoformat())).fetchone()["n"])
    if n >= 3:
        return "Hai saltato troppi banchetti negli ultimi 60 giorni: per ora non puoi crearne di nuovi."
    return None


def dati_da_modello(m, data_ora):
    t = TIPOLOGIE_PER_SLUG.get(m["tipologia"])
    return {
        "tema": (m["tema"] or "").strip() or (t["nome"] + " - " + m["locale"] if t else m["locale"]),
        "locale": m["locale"], "citta": m["citta"] or "", "data_ora": data_ora,
        "obiettivo": m["obiettivo"] or "", "descrizione": m["descrizione"] or "",
        "posti": int(m["posti"] or 8), "minimo": int(m["minimo"] or 4),
        "eta_min": int(m["eta_min"] or 18), "eta_max": int(m["eta_max"] or 65),
        "tipologia": m["tipologia"], "esclusivo_sel": bool(t and t["esclusiva"]),
        "raggio_km": m["raggio_km"], "gusto_limite": int(m["gusto_limite"] or 0),
        "spesa": m["spesa"], "dopo": m["dopo_cena"] or "", "cerchio_id": "",
        "su_richiesta": bool(m["su_richiesta"]), "lat": m["lat"], "lng": m["lng"],
    }


def crea_ricorrenze(conn):
    creati = 0
    ora = adesso_it()
    modelli = esegui(conn, """
        SELECT m.*, u.nome AS nome_utente FROM modelli_tavolo m
        JOIN utenti u ON u.id = m.utente_id
        WHERE COALESCE(m.ripeti_giorni, 0) > 0 AND m.prossima_data IS NOT NULL
          AND COALESCE(u.sospeso, 0) = 0
    """).fetchall()
    for m in modelli:
        passo = timedelta(days=int(m["ripeti_giorni"]))
        try:
            prossima = datetime.fromisoformat(m["prossima_data"])
        except (TypeError, ValueError):
            continue
        cambiato = False
        for _ in range(6):
            if prossima - timedelta(days=7) > ora:
                break
            if prossima > ora and not blocco_creazione(conn, m["utente_id"]) and m["tipologia"] in TIPOLOGIE_PER_SLUG:
                data_ora = prossima.isoformat(timespec="minutes")
                tavolo_id, errore = crea_banchetto(conn, m["utente_id"], m["nome_utente"],
                                                   dati_da_modello(m, data_ora))
                if tavolo_id:
                    notifica(conn, m["utente_id"], "nuovo_tavolo", m["locale"],
                             "Ho creato il tuo banchetto ricorrente: " + m["nome"],
                             url_for("dettaglio_tavolo", tavolo_id=tavolo_id))
                    creati += 1
            prossima += passo
            cambiato = True
        if cambiato:
            esegui(conn, "UPDATE modelli_tavolo SET prossima_data = ? WHERE id = ?",
                   (prossima.isoformat(timespec="minutes"), m["id"]))
    return creati


@app.route("/modelli")
@login_richiesto
def modelli():
    conn = get_db()
    righe = esegui(conn, "SELECT * FROM modelli_tavolo WHERE utente_id = ? ORDER BY id DESC",
                   (session["utente_id"],)).fetchall()
    conn.close()
    elenco = []
    for r in righe:
        d = dict(r)
        d["cosa"] = d.get("cosa") or "tipo"
        d["giorno_nome"] = GIORNI_IT[d["giorno_sett"]] if d.get("giorno_sett") is not None else None
        d["suggerita"] = prossimo_giorno(d["giorno_sett"], d.get("ora")) if d.get("giorno_sett") is not None else ""
        elenco.append(d)
    return render_template("modelli.html", modelli=elenco)


def _modello_proprio(conn, mid):
    m = esegui(conn, "SELECT * FROM modelli_tavolo WHERE id = ? AND utente_id = ?",
               (mid, session["utente_id"])).fetchone()
    if not m:
        conn.close()
        abort(404)
    return m


@app.route("/modelli/<int:mid>/crea", methods=["POST"])
@login_richiesto
def modello_crea(mid):
    conn = get_db()
    m = _modello_proprio(conn, mid)
    if (m["cosa"] or "tipo") == "giorno":
        conn.close()
        return redirect(url_for("nuovo_tavolo", data_ora=prossimo_giorno(m["giorno_sett"], m["ora"])))
    data_ora = request.form.get("data_ora", "").strip()
    try:
        quando = datetime.fromisoformat(data_ora)
    except ValueError:
        conn.close()
        flash("Scegli la data e l'ora del banchetto.")
        return redirect(url_for("modelli"))
    if quando <= adesso_it():
        conn.close()
        flash("La data del banchetto deve essere nel futuro.")
        return redirect(url_for("modelli"))
    blocco = blocco_creazione(conn, session["utente_id"])
    if blocco:
        conn.close()
        flash(blocco)
        return redirect(url_for("modelli"))
    tavolo_id, errore = crea_banchetto(conn, session["utente_id"], session.get("utente_nome"),
                                       dati_da_modello(m, quando.isoformat(timespec="minutes")))
    if errore:
        conn.close()
        flash(errore)
        return redirect(url_for("modelli"))
    conn.commit()
    conn.close()
    return redirect(url_for("dettaglio_tavolo", tavolo_id=tavolo_id))


@app.route("/modelli/<int:mid>/ripeti", methods=["POST"])
@login_richiesto
def modello_ripeti(mid):
    conn = get_db()
    m = _modello_proprio(conn, mid)
    scelta = request.form.get("ripeti", "")
    giorni = int(scelta) if scelta in ("7", "14", "28") else 0
    t = TIPOLOGIE_PER_SLUG.get(m["tipologia"])
    if giorni and t and t["esclusiva"]:
        conn.close()
        flash("I banchetti degli dei non si ripetono in automatico.")
        return redirect(url_for("modelli"))
    prossima = None
    if giorni:
        try:
            prossima = datetime.fromisoformat(request.form.get("data_ora", "").strip())
        except ValueError:
            conn.close()
            flash("Scegli la data e l'ora del prossimo banchetto.")
            return redirect(url_for("modelli"))
        if prossima <= adesso_it():
            conn.close()
            flash("La data del prossimo banchetto deve essere nel futuro.")
            return redirect(url_for("modelli"))
        prossima = prossima.isoformat(timespec="minutes")
    esegui(conn, "UPDATE modelli_tavolo SET ripeti_giorni = ?, prossima_data = ? WHERE id = ?",
           (giorni, prossima, mid))
    conn.commit()
    conn.close()
    flash("Ripetizione aggiornata.")
    return redirect(url_for("modelli"))


@app.route("/modelli/<int:mid>/elimina", methods=["POST"])
@login_richiesto
def modello_elimina(mid):
    conn = get_db()
    _modello_proprio(conn, mid)
    esegui(conn, "DELETE FROM modelli_tavolo WHERE id = ?", (mid,))
    conn.commit()
    conn.close()
    flash("Modello eliminato.")
    return redirect(url_for("modelli"))


def _profilo_costi(uid):
    c = getattr(request, "_profilo_costi", None)
    if c is None or c["uid"] != uid:
        info = info_badge(uid)
        conn = get_db()
        ass60 = esegui(conn, "SELECT COUNT(*) AS n FROM assenze WHERE utente_id = ? AND creato_il >= ?",
                       (uid, (adesso_it() - timedelta(days=60)).isoformat())).fetchone()["n"]
        adm = e_admin(conn, uid)
        conn.close()
        c = {"uid": uid, "serate": info["serate"], "assenze": info["assenze"], "ass60": int(ass60), "admin": bool(adm)}
        request._profilo_costi = c
    return c


def _costo_ingresso(uid, data_ora):
    pr = _profilo_costi(uid)
    if pr["admin"]:
        return 0
    if pr["assenze"] == 0 and (pr["serate"] == 0 or pr["serate"] >= 5):
        return 0
    try:
        ore = (datetime.fromisoformat(str(data_ora)) - adesso_it()).total_seconds() / 3600
    except (TypeError, ValueError):
        return 0
    base = 0 if ore > 24 else (5 if ore > 6 else 10)
    return base + min(20, 5 * pr["ass60"])


def _costo_ingresso_t(t):
    uid = session.get("utente_id")
    if not uid:
        return 0
    try:
        return _costo_ingresso(uid, t["data_ora"])
    except Exception:
        return 0


app.jinja_env.globals["costo_ingresso_t"] = _costo_ingresso_t


@app.route("/tavolo/<int:tavolo_id>/iscriviti", methods=["POST"])
@login_richiesto
def iscriviti(tavolo_id):
    conn = get_db()
    _f = esegui(conn, "SELECT foto_url FROM utenti WHERE id = ?", (session["utente_id"],)).fetchone()
    if not _f or not (_f["foto_url"] or "").strip():
        conn.close()
        flash("Aggiungi una foto personale al tuo profilo per prendere posto.")
        return redirect(url_for("modifica_profilo"))
    tavolo = esegui(conn, """
        SELECT posti_totali, eta_min, eta_max,
               (SELECT COUNT(*) FROM iscrizioni WHERE tavolo_id = ?) AS iscritti
        FROM tavoli WHERE id = ?
    """, (tavolo_id, tavolo_id)).fetchone()

    if not tavolo:
        conn.close()
        abort(404)

    io = utente_per_id(conn, session["utente_id"])
    mia_eta = eta_da(io["data_nascita"]) if io else None
    org = esegui(conn, "SELECT organizzatore_id FROM tavoli WHERE id = ?", (tavolo_id,)).fetchone()
    if org and org["organizzatore_id"] in relazioni_bloccate(conn, session["utente_id"]):
        conn.close()
        flash("Non puoi iscriverti a questo banchetto.")
        return redirect(url_for("home"))
    ha_limiti = tavolo["eta_min"] is not None or tavolo["eta_max"] is not None

    if ha_limiti and mia_eta is None:
        conn.close()
        flash("Per iscriverti completa il profilo con la data di nascita.")
        return redirect(url_for("modifica_profilo"))

    if mia_eta is not None and (
        (tavolo["eta_min"] is not None and mia_eta < tavolo["eta_min"])
        or (tavolo["eta_max"] is not None and mia_eta > tavolo["eta_max"])
    ):
        conn.close()
        flash("Questo banchetto è riservato a un'altra fascia d'età.")
        return redirect(request.referrer or url_for("home"))

    extra = esegui(conn, "SELECT su_richiesta, organizzatore_id, tema FROM tavoli WHERE id = ?",
                   (tavolo_id,)).fetchone()
    uid_r = session["utente_id"]
    if e_iscritto(conn, tavolo_id, uid_r):
        conn.close()
        return redirect(request.referrer or url_for("home"))
    gia_r = esegui(conn, "SELECT stato FROM richieste WHERE tavolo_id = ? AND utente_id = ?",
                   (tavolo_id, uid_r)).fetchone()
    if gia_r:
        conn.close()
        flash("Hai già una richiesta per questo banchetto.")
        return redirect(request.referrer or url_for("home"))
    lim = esegui(conn, "SELECT tipologia, tema, lat, lng, raggio_km, gusto_limite FROM tavoli WHERE id = ?",
                 (tavolo_id,)).fetchone()
    if lim and lim["raggio_km"]:
        pos_u = pos_da_cookie()
        if pos_u is None:
            conn.close()
            flash("Questo banchetto ha un limite di distanza: attiva la posizione per poterti iscrivere.")
            return redirect(request.referrer or url_for("home"))
        if lim["lat"] is not None and lim["lng"] is not None:
            km = distanza_km(pos_u[0], pos_u[1], lim["lat"], lim["lng"])
            if km > lim["raggio_km"]:
                conn.close()
                flash("Troppo lontano: sei a circa %d km dal locale e il limite è %d km." % (round(km), lim["raggio_km"]))
                return redirect(request.referrer or url_for("home"))
    if lim and lim["gusto_limite"]:
        richiesti = interessi_tavolo(lim["tipologia"], lim["tema"])
        miei = set_interessi((io["interessi"] if io else "") or "")
        if richiesti and not (miei & set_interessi(", ".join(richiesti))):
            conn.close()
            flash("Questo banchetto è per chi condivide un interesse con la tipologia: " + ", ".join(sorted(richiesti)[:5]) + ".")
            return redirect(request.referrer or url_for("home"))
    pieno = tavolo["iscritti"] + _riservati(conn, tavolo_id, session["utente_id"]) >= tavolo["posti_totali"]
    if pieno or extra["su_richiesta"]:
        stato_r = "coda" if pieno else "attesa"
        try:
            esegui(conn, "INSERT INTO richieste (tavolo_id, utente_id, stato, creato_il) VALUES (?, ?, ?, ?)",
                   (tavolo_id, uid_r, stato_r, datetime.now().isoformat()))
            if stato_r == "attesa":
                notifica(conn, extra["organizzatore_id"], "richiesta", extra["tema"],
                         f"{session.get('utente_nome')} chiede di partecipare al tuo tavolo",
                         url_for("dettaglio_tavolo", tavolo_id=tavolo_id), uid_r)
            conn.commit()
            flash("Richiesta inviata: l'organizzatore la valuterà." if stato_r == "attesa"
                  else "Il banchetto è completo: sei in lista d'attesa.")
        except IntegrityError:
            conn.rollback()
        conn.close()
        return redirect(request.referrer or url_for("home"))
    costo = 0
    if tavolo["iscritti"] < tavolo["posti_totali"] and extra["organizzatore_id"] != uid_r:
        _d = esegui(conn, "SELECT data_ora FROM tavoli WHERE id = ?", (tavolo_id,)).fetchone()
        costo = _costo_ingresso(uid_r, _d["data_ora"] if _d else None)
        if costo > 0:
            ok_s, msg_s = spendi_alx(conn, uid_r, costo, "ingresso")
            if not ok_s:
                conn.close()
                flash("Per prendere posto adesso servono %d stateri. %s" % (costo, msg_s))
                return redirect(request.referrer or url_for("home"))
            esegui(conn, "INSERT INTO quote_ingresso (tavolo_id, utente_id, importo, creato_il) VALUES (?, ?, ?, ?)",
                   (tavolo_id, uid_r, costo, adesso_it().isoformat()))
    if tavolo["iscritti"] < tavolo["posti_totali"]:
        try:
            esegui(conn,
                   "INSERT INTO iscrizioni (tavolo_id, utente_id, iscritto_il) VALUES (?, ?, ?)",
                   (tavolo_id, session["utente_id"], datetime.now().isoformat()))
            info = esegui(conn, "SELECT tema, organizzatore_id, min_partecipanti FROM tavoli WHERE id = ?",
                          (tavolo_id,)).fetchone()
            link_t = url_for("dettaglio_tavolo", tavolo_id=tavolo_id)
            if info and info["organizzatore_id"] != session["utente_id"]:
                notifica(conn, info["organizzatore_id"], "iscrizione", info["tema"],
                         f"{session.get('utente_nome')} ha preso posto al tuo banchetto",
                         link_t, session["utente_id"])
            totale = esegui(conn, "SELECT COUNT(*) AS n FROM iscrizioni WHERE tavolo_id = ?",
                            (tavolo_id,)).fetchone()["n"]
            if info and info["min_partecipanti"] and totale == info["min_partecipanti"]:
                for r in esegui(conn, "SELECT utente_id FROM iscrizioni WHERE tavolo_id = ?",
                                (tavolo_id,)).fetchall():
                    notifica(conn, r["utente_id"], "confermato", info["tema"],
                             "Il banchetto è confermato: è stato raggiunto il numero minimo di partecipanti",
                             link_t)
            _avviso_pochi_posti(conn, tavolo_id, link_t)
            conn.commit()
            if costo > 0:
                flash("Hai preso posto: %d stateri di ingresso." % costo)
        except IntegrityError:
            conn.rollback()
    conn.close()
    return redirect(request.referrer or url_for("home"))


def _avviso_pochi_posti(conn, tavolo_id, link_t):
    t = esegui(conn, "SELECT tema, posti_totali, locale_id, avviso_pochi FROM tavoli WHERE id = ?", (tavolo_id,)).fetchone()
    if not t or t["avviso_pochi"] or int(t["posti_totali"] or 0) < 4:
        return
    n = int(esegui(conn, "SELECT COUNT(*) AS n FROM iscrizioni WHERE tavolo_id = ?", (tavolo_id,)).fetchone()["n"])
    libero = int(t["posti_totali"]) - n - _riservati(conn, tavolo_id)
    if libero < 1 or libero > 2:
        return
    righe = esegui(conn, """
        SELECT u.id FROM utenti u
        WHERE COALESCE(u.notif_tavoli, 1) = 1
          AND u.id NOT IN (SELECT utente_id FROM iscrizioni WHERE tavolo_id = ?)
          AND (u.id IN (SELECT utente_id FROM preferiti WHERE tavolo_id = ?)
               OR u.id IN (SELECT utente_id FROM locali_seguiti WHERE locale_id = ?))
        LIMIT 50
    """, (tavolo_id, tavolo_id, t["locale_id"] or -1)).fetchall()
    testo = "Resta 1 solo posto: prendilo prima che finisca" if libero == 1 else "Restano solo 2 posti: prendili prima che finiscano"
    for r in righe:
        notifica(conn, r["id"], "pochi_posti", t["tema"], testo, link_t)
    esegui(conn, "UPDATE tavoli SET avviso_pochi = 1 WHERE id = ?", (tavolo_id,))


def _ore_mancanti(data_ora):
    try:
        return (datetime.fromisoformat(str(data_ora)) - adesso_it()).total_seconds() / 3600
    except (TypeError, ValueError):
        return None


def _penale(conn, uid, importo):
    importo = int(importo)
    if importo <= 0 or e_admin(conn, uid):
        return 0
    r = esegui(conn, "SELECT saldo FROM wallet_alx WHERE utente_id = ?", (uid,)).fetchone()
    tolti = min(importo, int(r["saldo"] or 0)) if r else 0
    if tolti > 0:
        esegui(conn, "UPDATE wallet_alx SET saldo = saldo - ? WHERE utente_id = ?", (tolti, uid))
        _usa_lotti(conn, uid, tolti)
        esegui(conn, "INSERT INTO wallet_alx_mov (utente_id, tipo, importo, creato_il) VALUES (?, 'penale', ?, ?)",
               (uid, tolti, adesso_it().isoformat()))
    return tolti


@app.route("/tavolo/<int:tavolo_id>/annulla", methods=["POST"])
@login_richiesto
def annulla_iscrizione(tavolo_id):
    conn = get_db()
    tavolo = esegui(conn, "SELECT organizzatore_id FROM tavoli WHERE id = ?", (tavolo_id,)).fetchone()

    if not tavolo:
        conn.close()
        abort(404)

    if tavolo["organizzatore_id"] == session["utente_id"]:
        flash("L'organizzatore non può annullare l'iscrizione al proprio banchetto.")
    else:
        _tt = esegui(conn, "SELECT data_ora FROM tavoli WHERE id = ?", (tavolo_id,)).fetchone()
        _tardi = False
        try:
            _dt = datetime.fromisoformat(str(_tt["data_ora"]))
            _tardi = _dt - timedelta(hours=6) <= adesso_it().replace(tzinfo=None) < _dt
        except (TypeError, ValueError):
            pass
        esegui(conn,
               "DELETE FROM iscrizioni WHERE tavolo_id = ? AND utente_id = ?",
               (tavolo_id, session["utente_id"]))
        _ore = _ore_mancanti(_tt["data_ora"])
        penale = 0
        if _ore is not None and 0 < _ore <= 24:
            penale = _penale(conn, session["utente_id"], 5 if _ore > 6 else (15 if _ore > 1 else 25))
        if _tardi and not esegui(conn, "SELECT 1 AS ok FROM assenze WHERE tavolo_id = ? AND utente_id = ?",
                                 (tavolo_id, session["utente_id"])).fetchone():
            esegui(conn, "INSERT INTO assenze (tavolo_id, utente_id, creato_il) VALUES (?, ?, ?)",
                   (tavolo_id, session["utente_id"], datetime.now().isoformat()))
        riga_t = esegui(conn, "SELECT tema FROM tavoli WHERE id = ?", (tavolo_id,)).fetchone()
        notifica(conn, tavolo["organizzatore_id"], "annullo", riga_t["tema"],
                 f"{session.get('utente_nome')} ha annullato la partecipazione",
                 url_for("dettaglio_tavolo", tavolo_id=tavolo_id), session["utente_id"])
        promuovi_coda(conn, tavolo_id)
        conn.commit()
        flash(("Hai annullato a meno di 6 ore dalla serata: conta come assenza." if _tardi else "Iscrizione annullata.")
              + (" Penale: %d stateri." % penale if penale else ""))
    conn.close()
    return redirect(url_for("dettaglio_tavolo", tavolo_id=tavolo_id))


@app.route("/tavolo/<int:tavolo_id>/elimina", methods=["POST"])
@login_richiesto
def elimina_tavolo(tavolo_id):
    conn = get_db()
    tavolo = esegui(conn, "SELECT organizzatore_id, alx_pagati, data_ora, tema FROM tavoli WHERE id = ?", (tavolo_id,)).fetchone()

    if not tavolo:
        conn.close()
        abort(404)

    if tavolo["organizzatore_id"] != session["utente_id"]:
        conn.close()
        abort(403)

    _importo = int(tavolo["alx_pagati"] or 0)
    if _importo > 0 and str(tavolo["data_ora"]) > adesso_it().replace(tzinfo=None).isoformat(timespec="minutes"):
        if _rimborsa_alx(conn, tavolo["organizzatore_id"], _importo, "banchetto «" + (tavolo["tema"] or "") + "» eliminato"):
            flash("Ti sono stati restituiti %d stateri." % _importo)
        else:
            flash("Gli stateri pagati ti verranno restituiti a breve.")
    pen = 0
    _ore = _ore_mancanti(tavolo["data_ora"])
    _altri = esegui(conn, "SELECT utente_id FROM iscrizioni WHERE tavolo_id = ? AND utente_id != ?",
                    (tavolo_id, session["utente_id"])).fetchall()
    if _ore is not None and _ore > 0 and _altri:
        for a in _altri:
            notifica(conn, a["utente_id"], "annullo", tavolo["tema"] or "Banchetto",
                     "L'organizzatore ha annullato il banchetto: gli stateri di ingresso ti vengono restituiti.",
                     url_for("home"))
        if _ore <= 48:
            pen = _penale(conn, session["utente_id"], 20 if _ore > 24 else 50)
    if str(tavolo["data_ora"]) > adesso_it().replace(tzinfo=None).isoformat(timespec="minutes"):
        for q in esegui(conn, "SELECT utente_id, importo FROM quote_ingresso WHERE tavolo_id = ?", (tavolo_id,)).fetchall():
            _rimborsa_alx(conn, q["utente_id"], q["importo"], "banchetto «" + (tavolo["tema"] or "") + "» eliminato")
    esegui(conn, "DELETE FROM quote_ingresso WHERE tavolo_id = ?", (tavolo_id,))
    esegui(conn, "DELETE FROM richieste WHERE tavolo_id = ?", (tavolo_id,))
    esegui(conn, "DELETE FROM preferiti WHERE tavolo_id = ?", (tavolo_id,))
    esegui(conn, "DELETE FROM messaggi WHERE tavolo_id = ?", (tavolo_id,))
    esegui(conn, "DELETE FROM valutazioni_criteri WHERE tavolo_id = ?", (tavolo_id,))
    esegui(conn, "DELETE FROM compatibilita WHERE tavolo_id = ?", (tavolo_id,))
    esegui(conn, "DELETE FROM presenze WHERE tavolo_id = ?", (tavolo_id,))
    esegui(conn, "DELETE FROM valutazioni_locale WHERE tavolo_id = ?", (tavolo_id,))
    esegui(conn, "DELETE FROM assenze WHERE tavolo_id = ?", (tavolo_id,))
    esegui(conn, "DELETE FROM iscrizioni WHERE tavolo_id = ?", (tavolo_id,))
    esegui(conn, "DELETE FROM tavoli WHERE id = ?", (tavolo_id,))
    conn.commit()
    conn.close()
    flash("Banchetto eliminato." + (" Penale: %d stateri." % pen if pen else ""))
    return redirect(url_for("home"))


@app.route("/sw.js")
def service_worker():
    risposta = send_from_directory(app.static_folder, "sw.js", mimetype="application/javascript")
    risposta.headers["Service-Worker-Allowed"] = "/"
    risposta.headers["Cache-Control"] = "no-cache"
    return risposta


if __name__ == "__main__":
    app.run(debug=True, host="0.0.0.0", port=5000)
