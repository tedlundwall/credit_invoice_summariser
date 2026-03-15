import os


def startup_message():
    msg = "Program is starting. \nWorking directory: " + os.getcwd()
    print(msg)
