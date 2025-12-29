from configparser import ConfigParser


def load_config(file, section="postgresql"):
    parser = ConfigParser()
    parser.read(file)

    config = {}
    if parser.has_section(section):
        params = parser.items(section)
        for param in params:
            config[param[0]] = param[1]
    else:
        raise Exception(f"Section {section} not found in the {file} file")
    return config
