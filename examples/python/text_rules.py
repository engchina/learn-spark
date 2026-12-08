def has_ascii_digit(line):
    return any("0" <= char <= "9" for char in line)
