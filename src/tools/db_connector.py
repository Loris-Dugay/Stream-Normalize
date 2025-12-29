import psycopg2


def connect(config):
    try:
        with psycopg2.connect(**config) as conn:
            print("Connected to the Postgresql server.")
            return conn
    except (psycopg2.DatabaseError, Exception) as error:
        print(error)
