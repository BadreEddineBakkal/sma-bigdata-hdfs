KAFKA_BROKER = 'localhost:9092'

KAFKA_TOPIC_TRAFIC = 'hdfs-trafic'      
KAFKA_TOPIC_ANALYSE = 'hdfs-analyse'    
KAFKA_TOPIC_DECISIONS = 'hdfs-decisions'

HDFS_URL = 'http://localhost:9870'
HDFS_USER = 'hdoop'  # اليوزر لي كيتكونيكتا لـ HDFS

HDFS_DATA_PATH = '/data'
HDFS_AUDIT_LOG_PATH = '/usr/local/hadoop/logs/hdfs-audit.log' # غيبقى هنا غير لتفادي الخطأ، ولكن Moniteur مابقاش كيستعملو