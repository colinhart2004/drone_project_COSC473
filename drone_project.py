'''
python -m pip install codrone-edu pandas boto3 python-dotenv
python drone_project.py

Note for if you want to test out the fake drone class
1. create a file called .env in the same folder as this python file

2. the .env file should have this format
AWS_ACCESS_KEY_ID=
AWS_SECRET_ACCESS_KEY=
AWS_SESSION_TOKEN=
AWS_DEFAULT_REGION=

in AWS academy learner lab, after you start the lab press the AWS Details button 
next to AWS CLI: press the show button
that is where you will find all of the information to fill out the .env file 

there is a boolean value USE_FAKE, it is currently set to true. when we go to test make sure we switch it to false.
'''

# all of the imports needed for the code
from botocore.exceptions import ClientError, BotoCoreError
from codrone_edu.drone import *
from kafka import KafkaProducer
import time, json
from dotenv import load_dotenv
load_dotenv()
import pandas as pd
import random
import logging
import boto3
import os

'''
SENSORS LIST:
1. Accelerometer - For sensing acceleration
2. Gyroscope - For sensing rotation
3. Barometer - For sensing height and pressure
4. Front range - For sensing obstacles ahead
5. Bottom range - For sensing distance to the ground
6. Color - For sensing surface colors
7. Optical Flow - For sensing relative position

DATA GATHERED:
data[0] Altitude time stamp
data[1] Temperature in Celsius
data[2] Pressure (Pascals)
data[3] Elevation output from barometer (meters)
data[4] Height value output from bottom range sensor (meters)
data[5] Motion data time stamp
data[6] acceleration X Int16 2 Byte -1568 ~ 1568 (-156.8 ~ 156.8) m/s2 x 10 X
data[7] acceleration Y Int16 2 Byte -1568 ~ 1568 (-156.8 ~ 156.8) m/s2 x 10 Y
data[8] acceleration Z Int16 2 Byte -1568 ~ 1568 (-156.8 ~ 156.8) m/s2 x 10 Z
data[9] gyroRoll: Int16 2 Byte -2000 ~ 2000 degree/second Roll
data[10] gyroPitch Int16 2 Byte -2000 ~ 2000 degree/second Pitch
data[11] gyroYaw Int16 2 Byte -2000 ~ 2000 degree/second Yaw
data[12] angleRoll Int16 2 Byte -180 ~ 180 degree Roll
data[13] anglePitch Int16 2 Byte -180 ~ 180 degree Pitch
data[14] angleYaw Int16 2 Byte -180 ~ 180 degree Yaw
data[15] Position data time stamp
data[16] x Float32 4 Byte - X axis in meters
data[17] y Float32 4 Byte - Y axis in meters
data[18] z Float32 4 Byte - z axis in meters
data[19] Range sensor data time stamp
data[20] Front range sensor (millimeters)
data[21] Bottom range sensor (millimeters)
data[22] Drone state time stamp
data[23] modeSystem (system operating mode)
data[24] modeFlight (flight controller operating mode)
data[25] modeControlFlight (flight control mode)
data[26] modeMovement (moving state)
data[27] headless (headless setting status)
data[28] sensorOrientation (sensor orientation)
data[29] battery parcentage level
data[30] current speed setting
'''

#seconds to breakup data to data 
RUN_UNIT = 0.5
#total units to run before end
RUN_INTERVAL = 120

# class to create fake drone data because I want to test to make sure code works
class FakeDrone:
    # so pair works
    def pair(self):
        print("[fake] paired")

    # so connect works
    def connect(self):
        print("[fake] connected")

    # so close works
    def close(self):
        print("[fake] closed")

    # randomly generate sensor data
    def get_sensor_data(self, delay=0.1):
        time.sleep(delay * 5)  # simulate the real ~0.5 s call
        t = time.time()
        return [
            t,                                  # 0 altitude timestamp
            round(random.uniform(20, 25), 1),   # 1 temperature C
            random.uniform(100000, 101500),     # 2 pressure Pa
            random.uniform(0, 2),               # 3 elevation m
            random.uniform(0, 2),               # 4 height m
            t,                                  # 5 motion timestamp
            random.randint(-5, 5),              # 6 accel x
            random.randint(-5, 5),              # 7 accel y
            random.randint(90, 100),            # 8 accel z (~9.8 m/s2 x 10)
            random.randint(-10, 10),            # 9 gyro roll
            random.randint(-10, 10),            # 10 gyro pitch
            random.randint(-10, 10),            # 11 gyro yaw
            random.randint(-5, 5),              # 12 angle roll
            random.randint(-5, 5),              # 13 angle pitch
            random.randint(-180, 180),          # 14 angle yaw
            t,                                  # 15 position timestamp
            random.uniform(-1, 1),              # 16 x
            random.uniform(-1, 1),              # 17 y
            random.uniform(0, 2),               # 18 z
            t,                                  # 19 range timestamp
            random.randint(50, 1500),           # 20 front range mm
            random.randint(50, 1500),           # 21 bottom range mm
            t,                                  # 22 state timestamp
            0, 0, 0, 0, 0, 0,                   # 23-28 modes
            random.randint(50, 100),            # 29 battery
            0,                                  # 30 speed setting
        ]

    # get color data sense the actual get_sensor_data does not collect color for some reason
    def get_front_color(self):
        return random.choice(["red", "green", "blue", "white", "black"])

    def get_back_color(self):
        return random.choice(["red", "green", "blue", "white", "black"])


# collect all of the sensor data from the drone
def collect_data():
    data = drone.get_sensor_data()
    return {
        "timestamp": time.time(), # Computer's clock (not drone associated)
        "height_m": data[4], # Bottom Range
        "angle_roll": data[12], # Gyroscope
        "angle_pitch": data[13], # Gyroscope
        "angle_yaw": data[14], # Gyroscope
        "battery": data[29], # State Data
    }

# code to create a s3_bucket assuming one is not already created
def create_s3_bucket(bucket_name, region='us-east-1'):
    try:
        s3_client = boto3.client('s3', region_name=region)
        kwargs = {}
        if region != 'us-east-1':
            kwargs['CreateBucketConfiguration'] = {'LocationConstraint': region}
        s3_client.create_bucket(Bucket=bucket_name, **kwargs)
    except (ClientError, BotoCoreError) as e:
        logging.error(e)
        return False
    return True

# code to upload a file to an s3 bucket
def upload_file(file_name, bucket, object_name=None):
    if object_name is None:
        object_name = os.path.basename(file_name)
    try:
        boto3.client('s3').upload_file(file_name, bucket, object_name)
    except (ClientError, BotoCoreError) as e:
        logging.error(e)
        return False
    return True

# boolean value to let me use fake drone to test, PLEASE SWITCH TO FALSE BEFORE RUNNING FOR REAL!!!
USE_FAKE = True

# select what drone to use
if USE_FAKE:
    drone = FakeDrone()
else:
    drone = Drone()

# the lessons used connect() but the official documentation used pair() we will figure out later
drone.pair()      
drone.connect()

#create out Kafka producer which will send json data of our data payload to localhost:9092
producer = KafkaProducer(
    bootstrap_servers='localhost:9092',
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

# create the rows to store data as well as a next_time to prevent against possible negative times later
#rows = []
next_time = time.monotonic()

try:
    #run spark structure streaming module to pickup Kafka payload

    # will run until RUN_INTERVAL * RUN_UNIT seconds pass
    for i in range (RUN_INTERVAL):
        # collect the data
        data = collect_data()
        # print the data and put in the global list
        print(data)
        #rows.append(data)
        # add data to kafka topic @ localhost:9092
        producer.send("drone_telemetry", data)

        # code to make sure it runs every second, prevents against possible weird bugs
        next_time += RUN_UNIT
        time.sleep(max(0, next_time - time.monotonic()))

# this will run upon pressing CTRL+C ending the while true loop and jumping to the finally clause
except KeyboardInterrupt:
    pass
finally:
    # store all of the data in a dataframe and store it in a csv file
    # df = pd.DataFrame(rows)
    # filename = f"drone_log_{time.strftime('%Y%m%d_%H%M%S')}.csv"
    # df.to_csv(filename, index=False)

    # close the drone connection
    drone.close()
    # stop the producer from exiting non-cleanly
    producer.flush()

    # create the bucket and upload the file as long as it is real drone data, not fake.
    # bucket_name = "drone-log-jc-2026" # IF YOU TEST PLEASE NOTE THE S3 FILES NEED TO HAVE UNIQUE NAMES
    # if not USE_FAKE:
    #     create_s3_bucket(bucket_name)
    #     if upload_file(filename, bucket_name):
    #         print("Uploaded to S3")