import tkinter as tk
import random

lines = random.randint(1, 10)

root = tk.Tk()
root.title("Invoice")

radio_buttons = ["Gemensam", "Ted", "Angie"]

vars = [tk.StringVar(root, radio_buttons[0]) for _ in range(lines)]

for row, _ in enumerate(vars):
    for idx, val in enumerate(radio_buttons):
        frame = tk.Frame(master=root)
        frame.grid(row=row, column=idx)
        radio = tk.Radiobutton(
            master=frame, text=val, variable=vars[row], value=val
        )
        radio.pack()

root.mainloop()

assigns = [i.get() for i in vars]
