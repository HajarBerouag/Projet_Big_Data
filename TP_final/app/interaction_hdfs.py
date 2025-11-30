import pyhdfs

HDFS_HOSTS = "namenode:9870"
HDFS_USER = "root"

fs = pyhdfs.HdfsClient(hosts=HDFS_HOSTS, user_name=HDFS_USER)

def create_dir(path):
    if not fs.exists(path):
        fs.mkdirs(path)
        print("[HDFS] Dossier créé :", path)
    else:
        print("[HDFS] Existe déjà :", path)

def write_file(path, content: bytes):
    if not fs.exists(path):
        fs.create(path, content)
        print("[HDFS] Fichier créé :", path)
    else:
        fs.append(path, content)
        print("[HDFS] Append :", path)

def read_file(path):
    if fs.exists(path):
        print(fs.open(path).read().decode("utf-8"))
    else:
        print("[HDFS] Fichier introuvable :", path)

def ls(path):
    print("[HDFS] Contenu de", path, ":", fs.listdir(path))


# EXEMPLES
if __name__ == "__main__":
    create_dir("/shopnow/debug")
    write_file("/shopnow/debug/test.txt", b"Hello HDFS\n")
    ls("/shopnow/debug")
    read_file("/shopnow/debug/test.txt")
